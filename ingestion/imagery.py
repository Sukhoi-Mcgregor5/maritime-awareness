"""Sentinel-1 radar and Sentinel-2 photographs from Microsoft Planetary Computer: keyless search and crops. Blocking; call from a thread.

Crops are asked for as compact numpy arrays. The browser loads its own pictures from the same address.
"""

import io
import logging
import re
import threading
import time
from collections import deque
from datetime import datetime

import httpx
import numpy as np

from ingestion import fetch
from ontology.sensors import OPTICAL, RADAR

log = logging.getLogger("imagery")
BASE = "https://planetarycomputer.microsoft.com/api"
_http = httpx.Client(timeout=httpx.Timeout(45, connect=10), headers={"User-Agent": "maritime-awareness/2.0"}, limits=httpx.Limits(max_connections=4, max_keepalive_connections=2, keepalive_expiry=20))
_lock, _calls, _times = threading.Lock(), deque(), {}
PER_MINUTE = 90
FIELDS = {"include": ["id", "collection", "geometry", "assets.granule-metadata.href", "properties.datetime", "properties.platform", "properties.eo:cloud_cover", "properties.sat:orbit_state",
                      "properties.sar:instrument_mode", "properties.sar:polarizations"], "exclude": ["links", "assets", "bbox"]}


class Unavailable(Exception):
    """The imagery service did not answer usefully."""


def _call(method, path, tries=2, limit=16 << 20, headers=None, **kw):
    for n in range(tries):
        with _lock:
            now = time.time()
            while _calls and now - _calls[0] > 60: _calls.popleft()
            if len(_calls) >= PER_MINUTE: raise Unavailable("Too many satellite requests this minute, try again shortly")
            _calls.append(now)
        try:
            with _http.stream(method, path if path.startswith("https://") else BASE + path, headers={"Accept-Encoding": "gzip"} | (headers or {}), **kw) as r:
                if r.status_code < 300: return fetch.Answer(r, b"".join(fetch.pieces(r, limit, 90)))
            why = f"HTTP {r.status_code}"
            if r.status_code < 500 and r.status_code != 429: break
        except (httpx.HTTPError, fetch.TooMuch) as e: why = f"{type(e).__name__} {e}"[:120]
        if n + 1 < tries: time.sleep(3)
    log.info("imagery request failed: %s", why)
    raise Unavailable("The satellite picture service is not answering. Try again in a few minutes")


def _ts(s): return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def _scene(f: dict) -> dict | None:
    """One pass in our own terms. The ring is the outline of real data, which is often much smaller than the bounding box."""
    p, g = f["properties"], f["geometry"]
    rings = [g["coordinates"][0]] if g["type"] == "Polygon" else [q[0] for q in g["coordinates"]]
    radar = f["collection"] == RADAR
    if radar and p.get("sar:instrument_mode") not in ("IW", "EW"): return None
    out = {"id": f["id"], "sensor": "radar" if radar else "optical", "collection": f["collection"], "ts": int(_ts(p["datetime"])), "platform": (p.get("platform") or "").replace("SENTINEL", "Sentinel").replace("sentinel", "Sentinel"),
           "cloud": None if radar else round(p.get("eo:cloud_cover") or 0), "ring": max(rings, key=len), "mode": p.get("sar:instrument_mode"), "ascending": p.get("sat:orbit_state") == "ascending"}
    if radar: out["bands"] = [b.lower() for b in p.get("sar:polarizations", [])][:2]
    else: out["meta"] = ((f.get("assets") or {}).get("granule-metadata") or {}).get("href")
    return out


def search(t0: float, t1: float, geometry=None, box=None, radar=True, optical=True, limit=200) -> list[dict]:
    """Passes over a GeoJSON geometry or a (south, west, north, east) box, newest first."""
    iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
    q = {"collections": [RADAR] * radar + [OPTICAL] * optical, "datetime": f"{iso(t0)}/{iso(t1)}", "limit": limit, "fields": FIELDS, "sortby": [{"field": "datetime", "direction": "desc"}]}
    q |= {"intersects": geometry} if geometry else {"bbox": [box[1], box[0], box[3], box[2]]}
    try: found = _call("POST", "/stac/v1/search", json=q).json()["features"]
    except (ValueError, KeyError): raise Unavailable("The satellite catalogue sent an unreadable answer") from None
    out = []
    for f in found:
        try: s = _scene(f)
        except (KeyError, TypeError, ValueError, IndexError): s = None       # a malformed record is not worth losing the rest for
        if s: out.append(s)
    return out


def scene(collection: str, name: str) -> dict:
    """One pass by its catalogue name."""
    try: s = _scene(_call("GET", f"/stac/v1/collections/{collection}/items/{name}").json())
    except (ValueError, KeyError, TypeError, IndexError): s = None
    if not s: raise Unavailable("That pass could not be read from the satellite catalogue")
    return s


def tile_time(scene: dict) -> int:
    """When a Sentinel-2 tile was really photographed. The catalogue gives the start of the whole recording, up to 15 minutes earlier."""
    if scene["id"] in _times: return _times[scene["id"]]
    t = scene["ts"]
    if u := scene.get("meta"):
        token = _call("GET", f"/sas/v1/token/{OPTICAL}").json()["token"]
        m = re.search(rb"<SENSING_TIME[^>]*>([^<]+)<", _call("GET", f"{u}?{token}", headers={"Range": "bytes=0-6000"}).content)
        if m: t = int(_ts(m[1].decode()))
        if len(_times) > 2000: _times.clear()
        _times[scene["id"]] = t
    return t


def _array(content: bytes, h: int, w: int) -> np.ndarray:
    """The picture, if it has the size asked for. The size a file claims is checked first: numpy would set aside whatever memory it names."""
    f = io.BytesIO(content)
    try:
        read = {(1, 0): np.lib.format.read_array_header_1_0, (2, 0): np.lib.format.read_array_header_2_0}[np.lib.format.read_magic(f)]
        shape, _, kind = read(f)
        if len(shape) != 3 or shape[1:] != (h, w) or not 0 < shape[0] <= 4 or kind.hasobject or kind.itemsize > 8: raise Unavailable("The satellite picture had an unexpected shape")
        f.seek(0)
        return np.load(f, allow_pickle=False)
    except (ValueError, EOFError, OSError, KeyError, SyntaxError, TypeError): raise Unavailable("The satellite picture could not be read") from None


def crop(scene: dict, box, w: int, h: int) -> np.ndarray:
    """(bands, h, w) for a (south, west, north, east) box. Radar: amplitudes of the two polarisations as float32, 0 where there is no data.
    Optical: near infrared, red, and scene classification as uint16."""
    q = [("collection", scene["collection"]), ("item", scene["id"]), ("return_mask", "false")]
    if scene["sensor"] == "radar":
        b = scene["bands"]          # square roots fit one byte per pixel: a quarter of the download, with finer steps where the sea is dark
        q += [("assets", x) for x in b] + [("asset_as_band", "true"), ("expression", ";".join(f"{x}**0.5*{k}" for x, k in zip(b, (4, 8)))), ("rescale", "0,255")]
    else: q += [("assets", x) for x in ("B08", "B04", "SCL")]
    r = _call("GET", f"/data/v1/item/bbox/{box[1]:.6f},{box[0]:.6f},{box[3]:.6f},{box[2]:.6f}/{w}x{h}.npy", params=q, limit=w * h * 32 + 4096)
    a = _array(r.content, h, w)
    if scene["sensor"] != "radar": return a
    f = a.astype(np.float32)
    del r, a
    f *= np.array([1 / 4, 1 / 8][:len(f)], np.float32)[:, None, None]
    return np.square(f, out=f)
