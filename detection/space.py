"""Satellite checks: is a ship where it says, and is anything there that says nothing?"""

import asyncio
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np

from config import settings
from database import db
from fleet import BUCKET, fleet, unpack
from ingestion import imagery, openwaters
from ontology.geo import dead_reckon, in_box, in_polygon, nm, shore_nm
from ontology.models import AREAS
from ontology.sensors import CLOUD, GHOST_M, M, OPTICAL, RADAR, along, edge, heading, metres, offset, shift

log = logging.getLogger("space")
db.ensure("""
CREATE TABLE IF NOT EXISTS space_checks(id INTEGER PRIMARY KEY, mmsi INTEGER, scene TEXT, collection TEXT, sensor TEXT, ts INTEGER, result TEXT, distance_m INTEGER, length_m INTEGER,
  lat REAL, lon REAL, note TEXT, extra TEXT, made INTEGER, UNIQUE(mmsi,scene));
CREATE TABLE IF NOT EXISTS space_scenes(scene TEXT, area TEXT, ts INTEGER, status TEXT, tiles TEXT, done INTEGER DEFAULT 0, tries INTEGER DEFAULT 0, cpu REAL DEFAULT 0, stats TEXT, meta TEXT, made INTEGER, PRIMARY KEY(scene,area));
CREATE TABLE IF NOT EXISTS space_objects(id INTEGER PRIMARY KEY, scene TEXT, area TEXT, ts INTEGER, lat REAL, lon REAL, length INTEGER, peak INTEGER, z REAL, n INTEGER, kind TEXT, mmsi INTEGER, distance_m INTEGER, note TEXT);
CREATE INDEX IF NOT EXISTS space_objects_ts ON space_objects(ts);
CREATE INDEX IF NOT EXISTS space_objects_mmsi ON space_objects(mmsi,ts) WHERE mmsi IS NOT NULL;
CREATE INDEX IF NOT EXISTS space_objects_scene ON space_objects(scene,area);
CREATE TABLE IF NOT EXISTS space_fixed(id INTEGER PRIMARY KEY, lat REAL, lon REAL, seen INTEGER, first INTEGER, last INTEGER);
CREATE INDEX IF NOT EXISTS space_fixed_lat ON space_fixed(lat);
""")


# ------------------------------------------------------------------ where a ship was
def interpolate(points, t):
    """Best position at time t from (ts, lat, lon, sog, cog) fixes: {lat, lon, err (metres), sog, cog, before, after} or None when we cannot say."""
    a = b = None
    for p in points:
        if p[0] <= t: a = p
        else:
            b = p
            break
    if not a and not b: return None
    if a and b:
        gap, w, d = max(1, b[0] - a[0]), (t - a[0]) / max(1, b[0] - a[0]), metres(*a[1:3], *b[1:3])
        still = d < 700 and (a[3] or 0) < 1 and (b[3] or 0) < 1
        if d / gap > 30 or gap > (43200 if still else 14400): return None             # 60 kn: not one ship sailing
        dl = (b[2] - a[2] + 180) % 360 - 180
        lat, lon = a[1] + (b[1] - a[1]) * w, (a[2] + dl * w + 180) % 360 - 180
        sog, cog = d / gap * 3600 / M, None
        if not still:
            # each end's own speed and course gives a second opinion; ships turn, so disagreement is uncertainty
            e = [metres(lat, lon, *dead_reckon(p[1], p[2], p[4], p[3] * (t - p[0]) / 3600)) for p in (a, b) if p[3] is not None and p[4] is not None]
            err = 60 + (sum(x * y for x, y in zip(e, (1 - w, w))) * .6 if len(e) == 2 else d * w * (1 - w))
            cog = heading_between(a, b) if d > 200 else a[4]
        else: err, sog = 60 + d * .6 + max(0, gap - 3600) / 3600 * 25, 0.0
        return {"lat": lat, "lon": lon, "err": round(err), "sog": round(sog, 1), "cog": cog, "before": t - a[0], "after": b[0] - t}
    p = a or b
    dt, v = abs(t - p[0]), p[3] or 0
    if dt > 7200: return None
    lat, lon = dead_reckon(p[1], p[2], p[4], v * (t - p[0]) / 3600) if v and p[4] is not None else p[1:3]
    return {"lat": lat, "lon": lon, "err": round(100 + (v * .35 + .5) * M * dt / 3600), "sog": v, "cog": p[4], "before": dt if a else None, "after": dt if b else None}


def heading_between(a, b):
    x, y = ((b[2] - a[2] + 180) % 360 - 180) * np.cos(np.radians(a[1])), b[1] - a[1]
    return float(np.degrees(np.arctan2(x, y)) % 360)


def picture(box, t) -> dict:
    """{mmsi: position at time t} for every ship we heard in a box around that time."""
    s, w, n, e = box
    wide, pts = (s - .15, w - .25, n + .15, e + .25), {}
    for b in range(int(t - 3600) // BUCKET, int(t + 3600) // BUCKET + 1):
        for r in db.read("SELECT mmsi,data FROM tracks WHERE bucket=?", (b,)):
            for p in unpack(r["data"]):
                if in_box(p[1], p[2], wide): pts.setdefault(r["mmsi"], []).append(p)
    out = {}
    for m, ps in pts.items():
        if (q := interpolate(sorted(ps), t)) and in_box(q["lat"], q["lon"], wide): out[m] = q
    return out


# ------------------------------------------------------------------ finding bright objects on dark water
def _box(a, r):
    """Mean over a (2r+1) square, shrinking at the edges."""
    for axis in (0, 1):
        n = a.shape[axis]
        c = np.concatenate([np.zeros_like(a[:1] if axis == 0 else a[:, :1], np.float64), np.cumsum(a, axis, np.float64)], axis)
        i = np.arange(n)
        lo, hi = np.maximum(0, i - r), np.minimum(n, i + r + 1)
        a = ((np.take(c, hi, axis) - np.take(c, lo, axis)) / (hi - lo).reshape((-1, 1) if axis == 0 else (1, -1))).astype(np.float32)
    return a


def _blocks(a, q):
    """Means over q x q blocks, the last row and column possibly narrower."""
    for axis in (0, 1):
        at = np.arange(0, a.shape[axis], q)
        a = np.add.reduceat(a, at, axis) / np.diff(np.append(at, a.shape[axis])).reshape((-1, 1) if axis == 0 else (1, -1)).astype(np.float32)
    return a


def _grow(a, q, shape): return np.repeat(np.repeat(a, q, 0), q, 1)[:shape[0], :shape[1]]


def contrast(a, valid, px):
    """How many standard deviations each pixel stands above the water around it, and that water's level in blocks of q pixels: (z, level, q)."""
    k, q = max(8, round(700 / px)), max(1, round(100 / px))                         # 700 m blocks give a first estimate that ships cannot spoil
    h, w = a.shape
    med = np.zeros((-(-h // k), -(-w // k)), np.float32)
    whole = float(np.median(a[valid])) if valid.any() else 0
    for i in range(med.shape[0]):
        for j in range(med.shape[1]):
            v = a[i * k:(i + 1) * k, j * k:(j + 1) * k][valid[i * k:(i + 1) * k, j * k:(j + 1) * k]]
            med[i, j] = np.median(v) if len(v) > k * k / 5 else whole
    y = _grow(med, k, a.shape)
    np.minimum(a, 2 * y, out=y, where=valid)
    r, first = max(2, round(500 / px / q)), _blocks(y, q)
    mean = _box(first, r)
    sd = np.sqrt(np.maximum(_box(_blocks(np.square(y, out=y), q), r) - mean * mean, 0))
    z = np.subtract(a, _grow(mean, q, a.shape), out=y)
    z /= _grow(np.maximum(sd, .12 * mean + .5), q, a.shape)
    return z, mean, q


class Cluttered(Exception):
    """So much of the crop is bright that single objects mean nothing."""


def components(mask, limit=40000):
    """Touching pixels grouped, allowing a one-pixel break."""
    ys, xs = np.nonzero(mask)
    if len(ys) > limit: raise Cluttered
    todo, out = set(zip(ys.tolist(), xs.tolist())), []
    while todo:
        stack, got = [todo.pop()], []
        while stack:
            y, x = stack.pop()
            got.append((y, x))
            for dy in (-2, -1, 0, 1, 2):
                for dx in (-2, -1, 0, 1, 2):
                    if (q := (y + dy, x + dx)) in todo:
                        todo.remove(q)
                        stack.append(q)
        out.append(np.array(got))
    return out


def open_water(lat, lon) -> float:
    """Nautical miles of water guaranteed around a place: the shoreline raster is coarse, so take what its surroundings can prove."""
    best, k = -9.0, np.cos(np.radians(lat))
    for i in (-1, 0, 1):
        for j in (-1, 0, 1):
            la, lo = np.floor((lat + i * .1) * 10 + 1e-6) / 10 + .075, np.floor((lon + j * .1) * 10 + 1e-6) / 10 + .025       # where the raster was sampled
            best = max(best, shore_nm(la, lo) - 60 * np.hypot(la - lat, (lo - lon) * k))
    return float(best) - 1.5          # land cells are 0.05 degrees wide


def water_mask(box, shape, px, least=.5):
    """True where a pixel is surely sea, judged in 700 m blocks."""
    k, (h, w), (s, west, n, e) = max(1, round(700 / px)), shape, box
    rows, cols = -(-h // k), -(-w // k)
    m = np.array([[open_water(n - (i + .5) * k / h * (n - s), west + (j + .5) * k / w * (e - west)) >= least for j in range(cols)] for i in range(rows)])
    return np.repeat(np.repeat(m, k, 0), k, 1)[:h, :w]


# Thresholds and the length fit were tuned on 13 Sentinel-1 scenes of 25-27 Dec 2026 against 98 ships whose AIS position was known within 300 m.
SEED, GROW = 11.0, 6.0
LENGTH_90 = 60          # metres; nine in ten length estimates were at least this close to the AIS length
LONGEST = 460           # the longest ships afloat are 400 m
PX = 20.0               # metres per pixel for radar: the sensor's true resolution, and a quarter of the data of the 10 m grid


def _length(c, amp, px, optical):
    """(metres, bearing) of the longest extent of the solid part of an object. Thin arms are sidelobes on radar (glare from a strong reflector) and wake in photographs."""
    sel = c[amp > (.45 * np.quantile(amp, .95) if optical else .15 * min(amp.max(), 2000))]
    have = set(map(tuple, sel.tolist()))
    solid = np.array([sum((y + i, x + j) in have for i in (-1, 0, 1) for j in (-1, 0, 1)) >= 4 for y, x in sel.tolist()])
    if solid.sum() >= 2: sel = sel[solid]
    if len(sel) < 2: return px, 0.0
    d = sel - sel.mean(0)
    axis = np.linalg.eigh(d.T @ d)[1][:, -1]
    return px * float(np.ptp(d @ axis) + 1), float(np.degrees(np.arctan2(axis[1], -axis[0])) % 180)


def objects(a, box, px, valid, optical=False) -> list[dict]:
    """Bright objects on water in one crop, strongest first: [{lat, lon, length (metres), peak, z (contrast), n (pixels)}]"""
    z = np.zeros(a.shape[1:], np.float32)
    level = []
    for band in a:
        t, mean, q = contrast(band, valid, px)
        z += np.square(np.maximum(t, 0, out=t), out=t)
        level.append(mean)
        del t
    z = np.sqrt(z, out=z)
    z[~valid] = 0
    (h, w), (s, west, n, e), out = z.shape, box, []
    for c in components(z > GROW):
        ys, xs = c[:, 0], c[:, 1]
        v = float(z[ys, xs].max())
        if v < SEED: continue
        amp = np.sqrt(sum(np.square(b[ys, xs] - m[ys // q, xs // q]) for b, m in zip(a, level)))
        y, x = float((ys * amp).sum() / amp.sum()), float((xs * amp).sum() / amp.sum())
        size, axis = _length(c, amp, px, optical)
        out.append({"lat": round(float(n - (y + .5) / h * (n - s)), 5), "lon": round(float(west + (x + .5) / w * (e - west)), 5), "length": round(size if optical else .82 * size + 11),
                    "peak": round(float(amp.max())), "z": round(v, 1), "n": len(c), "axis": round(axis)})
    return sorted(out, key=lambda o: -o["peak"])


def tidy(scene, objs) -> list[dict]:
    """Drop radar artefacts of stronger objects: sidelobe crosses, fragments, and the faint copies the pulse rate throws a few kilometres along the flight path."""
    out = []
    for o in sorted(objs, key=lambda o: -o["peak"]):
        for s in out:
            if s["peak"] < 3 * o["peak"] or abs(s["lat"] - o["lat"]) > .07: continue
            al, ac = (abs(x) for x in along(scene, (s["lat"], s["lon"]), (o["lat"], o["lon"])))
            d = (al * al + ac * ac) ** .5
            if d < 250 or s["peak"] >= 6 * o["peak"] and (d < 2000 and min(al, ac) < 40 + .12 * d or GHOST_M[0] < al < GHOST_M[1] and ac < 400): break
        else: out.append(o)
    return out


def expected(scene, p) -> dict:
    """Where a ship at p should appear in this picture, and how far off it may be. Radar shifts moving ships along the flight path."""
    b, m = shift(scene, p["lat"], p["lon"], p["sog"], p["cog"]) if scene["sensor"] == "radar" else (0.0, 0.0)
    lat, lon = offset(p["lat"], p["lon"], b, m)
    return {"lat": lat, "lon": lon, "shift": round(m), "tol": round(250 + p["err"] + .35 * m)}


def pair(objs, ships) -> dict:
    """{ship key: (object index, metres)}, closest relative to tolerance first; a wrong size counts against a pair."""
    cand = []
    for k, x in ships.items():
        for i, o in enumerate(objs):
            if abs(o["lat"] - x["lat"]) > .15: continue
            if (d := metres(x["lat"], x["lon"], o["lat"], o["lon"])) < x["tol"]:
                cand.append((d / x["tol"] + (.3 * abs(np.log(max(20, o["length"]) / max(20, x["length"]))) if x.get("length") else .2), k, i, d))
    out, used = {}, set()
    for _, k, i, d in sorted(cand):
        if k not in out and i not in used:
            used.add(i)
            out[k] = (i, round(d))
    return out


def around(lat, lon, half):
    """(south, west, north, east) reaching `half` metres from a place."""
    d = half / 111320
    k = d / max(.1, np.cos(np.radians(lat)))
    return lat - d, lon - k, lat + d, lon + float(k)


def inside(scene, lat, lon): return in_polygon(lat, lon, scene["ring"])


# ------------------------------------------------------------------ one ship, one picture
def ship(mmsi) -> dict:
    v = fleet.v.get(mmsi)
    if v: return {"name": v.name, "length": v.length or 0, "beam": v.beam or 0}
    r = db.read("SELECT name,length,beam FROM vessels WHERE mmsi=?", (mmsi,))
    return {"name": r[0]["name"] or "", "length": r[0]["length"] or 0, "beam": r[0]["beam"] or 0} if r else {"name": "", "length": 0, "beam": 0}


def track(mmsi, t0, t1, archive=False) -> tuple[list, str]:
    """(positions, remark). Our own reports; the network's archive is asked only for a check that somebody started, because its limits are per address."""
    if archive and settings.lookups:
        try:
            openwaters.track(mmsi, t0, t1)             # remembered for five minutes, so full_track does not ask again
            return fleet.full_track(mmsi, t0, t1), ""
        except openwaters.Busy: remark = "The wider ship network has reached its request limit, so only our own reports were used."
        except Exception as e:
            log.info("archive lookup failed: %s", type(e).__name__)
            remark = "The wider ship network did not answer, so only our own reports were used."
        return fleet.track(mmsi, t0, t1), remark
    return fleet.track(mmsi, t0, t1), ""


def fits(o, reported, scene=None) -> bool:
    """Is a measured length compatible with the length the ship reports? Radar smears a rolling or moving ship along the flight path, so extra length in that direction counts for little."""
    extra, slack = o["length"] - reported, LENGTH_90 + .15 * reported
    if not reported or abs(extra) <= slack: return True
    return 0 < extra <= 200 and scene is not None and scene["sensor"] == "radar" and abs((o["axis"] - heading(scene) + 90) % 180 - 90) < 25


def km(m): return f"{round(m, -1):,.0f} m" if m < 1000 else f"{m / 1000:.1f} km"


def judge(scene, p, me, objs, others, conditions) -> dict:
    """The verdict on one ship in one picture. `others` are neighbouring ships {mmsi: expected}, `conditions` what the picture itself allows."""
    x, L = expected(scene, p) | {"length": me["length"]}, me["length"]
    out = {"result": "unclear", "distance_m": None, "length_m": None, "lat": None, "lon": None}
    got = pair(objs, {"me": x, **others})
    near = sorted(((round(metres(x["lat"], x["lon"], o["lat"], o["lon"])), i) for i, o in enumerate(objs)), key=lambda q: q[0])
    owner = {i: k for k, (i, _) in got.items()}
    moved = f" A moving ship appears displaced on radar, here by about {km(x['shift'])}, and that is allowed for." if x["shift"] >= 100 else ""

    def at(i, d, result, note):
        o = objs[i]
        return out | {"result": result, "distance_m": d, "length_m": o["length"], "lat": o["lat"], "lon": o["lon"], "note": note}
    if "shore" in conditions: return out | {"note": conditions["shore"]}
    if "cloud" in conditions: return out | {"result": "cloud", "note": conditions["cloud"]}
    if "me" in got:
        i, d = got["me"]
        if "patchy" in conditions: return at(i, d, "unclear", f"Something bright was found {km(d)} from the expected position, but {conditions['patchy'][0].lower() + conditions['patchy'][1:]}. Look at the picture to decide.")
        size = objs[i]["length"]
        if x["tol"] > 1500:
            return at(i, d, "unclear", f"An object about {size} m long lies {km(d)} from the expected position, but the ship's place at that moment is only known to within {km(p['err'])}, so it could be another ship.")
        wake = scene["sensor"] == "optical" and (p["sog"] or 0) > 5 and L and size > L
        if fits(objs[i], L, scene) or wake and size < 2 * L + 150:
            why = "The ship does not report its length, so the size cannot be compared." if not L else f"The ship reports {L:.0f} m, which fits{' once its wake is allowed for' if wake and size > 1.1 * L else ' once the smearing of moving ships on radar is allowed for' if L and not fits(objs[i], L) else ''}."
            return at(i, d, "confirmed", f"A ship-sized object about {size} m long was found {km(d)} from the expected position. {why}{moved}")
        return at(i, d, "unclear", f"An object was found {km(d)} from the expected position, but it looks about {size} m long and the ship reports {L:.0f} m. It may be another ship, or two lying together.")
    if near and near[0][0] <= x["tol"]:
        d, i = near[0]
        k = owner.get(i)
        if k and metres(x["lat"], x["lon"], others[k]["lat"], others[k]["lon"]) < 400 and x["tol"] < 700:
            return at(i, d, "confirmed", f"An object was found {km(d)} from the expected position. Another ship, {others[k]['name'] or k}, reported lying alongside, and the two show as one shape about {objs[i]['length']} m long.")
        return at(i, d, "unclear", f"The only object close enough, {km(d)} away, fits another ship ({others[k]['name'] or k}) better." if k else f"An object was found {km(d)} away but could not be tied to this ship.")
    if why := conditions.get("faint") or conditions.get("patchy") or conditions.get("rough"): return out | {"note": f"No matching object was found, but {why[0].lower() + why[1:]}."}
    free = [(d, i) for d, i in near if i not in owner and d < 5000 and fits(objs[i], L, scene)]
    if free:
        d, i = free[0]
        return at(i, d, "unclear", f"Nothing at the expected position. A similar object {km(d)} away is not explained by any other ship we heard, so it may be this ship"
                  + (", with a wrong position report. " if (p["sog"] or 0) < 1 else ", off the straight line between its reports. ") + conditions.get("frozen", ""))
    because = ("the ship is too small to be sure of seeing it" if L and L < 120 else "the ship does not report its length" if not L else
               f"its position is only known to within {km(p['err'])}" if p["err"] > 350 or p["before"] is None or p["after"] is None else
               "land is close by" if open_water(x["lat"], x["lon"]) < 2 else None)
    if because: return out | {"note": f"No matching object was found, but {because}, so this proves nothing."}
    return out | {"result": "absent", "note": f"Open water where a {L:.0f} m ship should be easy to see: no matching object within 5 km of the position it reported. "
                  + (conditions.get("frozen") or "Its position reports may be wrong or falsified, or its satellite navigation disturbed. A time error in the reports can also cause this.")}


def frozen(points) -> str:
    """A working receiver wanders by a few metres even at anchor. Many reports of one exact spot are a sign of their own."""
    if len(points) < 6 or len({(p[1], p[2]) for p in points}) > 1 or points[-1][0] - points[0][0] < 10800: return ""
    return (f"Its reports repeat exactly the same coordinates for at least {(points[-1][0] - points[0][0]) / 3600:.0f} h, which a working receiver never does, even at anchor: "
            "a stuck or falsified position, or an old report being repeated by a relay.")


def look(scene, mmsi, p, stuck="") -> dict:
    """Fetch the picture around a ship's expected position and judge it. Not stored."""
    x, me = expected(scene, p), ship(mmsi)
    if not inside(scene, x["lat"], x["lon"]): return {"result": "unclear", "note": "The ship was outside this picture.", "distance_m": None, "length_m": None, "lat": None, "lon": None}
    optical = scene["sensor"] == "optical"
    px = 10.0 if optical else PX
    half = min(8000, max(5200, x["tol"] + 1000))
    box, n = around(x["lat"], x["lon"], half), int(2 * half / px)
    a = imagery.crop(scene, box, n, n)
    sea = water_mask(box, (n, n), px, 0)
    ok = a[0] > 0
    c, r, q = n // 2, int(200 / px), int(1500 / px)
    mid = lambda m, k: float(m[max(0, c - k):c + k, max(0, c - k):c + k].mean())
    cond = {"frozen": stuck}
    if mid(ok, r) < .9: return {"result": "unclear", "note": "The expected position is at the edge of this picture, where there is no data.", "distance_m": None, "length_m": None, "lat": None, "lon": None}
    if optical:
        cloudy, land = np.isin(a[2], CLOUD), np.isin(a[2], (4, 5))
        thick = _box(cloudy.astype(np.float32), int(150 / px)) > .4          # ships are often classified as cloud too, but they are narrow
        here, whole = mid(cloudy, q), float(cloudy.mean())
        if mid(cloudy, int(500 / px)) > .3 or whole > .6: cond["cloud"] = f"Cloud or its shadow covers {max(mid(cloudy, int(500 / px)), whole) * 100:.0f}% of the area, so the sea surface cannot be judged."
        elif here > .03: cond["patchy"] = f"Broken cloud covers {here * 100:.0f}% of the area, and small clouds look like ships at this resolution"
        bands = np.maximum(a[:2].astype(np.float32) - 1000, 0) + 20          # reflectance is stored with an offset of 1000; 20 keeps black water above the noise
    else: land, bands = None, a
    dry = np.zeros((n, n), bool) if sea.all() else ~sea & ~_not_land(bands[0], ok, px, land)
    valid = ok & ~dry & ~thick if optical else ok & ~dry
    if mid(dry, int(400 / px)) > .03: cond["shore"] = "The ship was in port or close against the shore, where quays, cranes and buildings cannot be told from ships."
    if not optical and valid.any() and (level := float(np.median(bands[0][valid]))) > 110: cond["rough"] = f"the sea was rough and bright on radar ({level:.0f} against about 50 in calm water), which hides ships"
    try: objs = objects(bands, box, px, valid, optical)
    except Cluttered: objs, cond["rough"] = [], "the sea surface was too bright and broken up to pick out single ships"
    if not optical: objs = tidy(scene, objs)
    if scene["mode"] == "EW":                          # the wide radar mode is twice as coarse; on 12 ships it added about 130 m
        for o in objs: o["length"] = max(20, o["length"] - 130)
    longest = LONGEST + (500 if optical and (p["sog"] or 0) > 5 else 0)          # a photograph shows hull and wake as one
    for o in objs:             # longer than any ship: shore, cloud or a pier
        if o["length"] > longest and metres(o["lat"], o["lon"], x["lat"], x["lon"]) < o["length"] / 2 + 300: cond.setdefault("shore", "A structure or shoreline larger than any ship lies at the expected position, so a ship cannot be told apart from it.")
    objs = [o for o in objs if o["length"] <= longest]
    if _something(bands, ok, c, int(x["tol"] / px)): cond["faint"] = "something bright does lie inside the search circle, though it could not be measured. Look at the picture to decide"
    pic = picture(box, scene["ts"])
    pic.pop(mmsi, None)
    others = {}
    for m, q in pic.items():
        e = expected(scene, q)
        if in_box(e["lat"], e["lon"], box) and e["tol"] < 4000: others[m] = e | {k: v for k, v in ship(m).items() if k != "beam"}
    v = judge(scene, p, me, objs, others, cond)
    v["extra"] = {"expected": [round(x["lat"], 5), round(x["lon"], 5)], "tol_m": x["tol"], "err_m": p["err"], "shift_m": x["shift"], "sog": p["sog"], "ship_m": me["length"] or None, "heard": len(others),
                  "objects": [[o["lat"], o["lon"], o["length"]] for o in objs if metres(o["lat"], o["lon"], x["lat"], x["lon"]) < 5000][:40]}
    return v


def _something(bands, ok, c, r) -> bool:
    """A second, simpler test, independent of the masks and grouping above: any bright spot inside the circle rules out saying nothing was there."""
    y, x = np.ogrid[-c:ok.shape[0] - c, -c:ok.shape[1] - c]
    spot = ok & (y * y + x * x <= r * r)
    for b in bands:
        mid = np.median(b[ok]) if ok.any() else 0
        if (b[spot] > mid + 8 * 1.4826 * np.median(np.abs(b[ok] - mid)) + 1).sum() >= 3: return True
    return False


def _not_land(band, ok, px, land):
    """Near a coast the shoreline raster cannot separate sea from shore, so treat large bright regions as land."""
    if land is not None: big = land
    else: big = _box(np.where(ok, band, 0), int(150 / px)) > 2.2 * max(20, float(np.percentile(band[ok], 20)) if ok.any() else 20)
    return ~(_box(big.astype(np.float32), int(200 / px)) > .45)


def check(mmsi: int, scene: dict, pts=None) -> dict:
    """Look for a ship in one pass and remember the answer. Uses our own reports unless given others."""
    t = scene["ts"] = imagery.tile_time(scene) if scene["sensor"] == "optical" else scene["ts"]
    pts = [q for q in pts if abs(q[0] - t) < 43200] if pts is not None else track(mmsi, t - 43200, t + 43200)[0]
    p = interpolate(pts, t)
    if p is None or p["err"] > 6000:
        v = {"result": "unclear", "distance_m": None, "length_m": None, "lat": None, "lon": None, "extra": {}, "note": "We did not hear the ship close enough to the time of this pass to know where to look."}
    else: v = look(scene, mmsi, p, frozen(pts))
    db.write("INSERT OR REPLACE INTO space_checks(mmsi,scene,collection,sensor,ts,result,distance_m,length_m,lat,lon,note,extra,made) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
             (mmsi, scene["id"], scene["collection"], scene["sensor"], t, v["result"], v["distance_m"], v["length_m"], v["lat"], v["lon"], v["note"], json.dumps(v.get("extra") or {}), int(time.time())))
    return v | {"scene": scene["id"], "sensor": scene["sensor"], "ts": t}


def raise_absent(mmsi, v):
    """Event loop only."""
    s = fleet.v.get(mmsi)
    if s and v["result"] == "absent" and time.time() - v["ts"] < 7 * 86400:
        fleet.engine.raise_alert("absent", s, 2, "No ship on radar where it reported being" if v["sensor"] == "radar" else "No ship in the satellite photograph where it reported being",
                                 {"scene": v["scene"], "sensor": v["sensor"], "taken": v["ts"], "expected": v["extra"]["expected"], "note": v["note"]}, cooldown=3 * 86400)


# ------------------------------------------------------------------ which passes saw a ship
_passes: dict[int, tuple] = {}


def passes(mmsi: int, days: int = 14, archive=False) -> dict:
    """Recent pictures that covered the ship where it was at that moment: {"passes": [...], "unknown": how many we had to leave out, "remark"}"""
    now = time.time()
    if (c := _passes.get(mmsi)) and now - c[0] < 600 and c[1] == days and (c[3] or not archive): return c[2]
    t0 = now - days * 86400
    pts, remark = track(mmsi, t0 - 7200, now, archive)
    found, windows = {}, []
    for k in range(-(-days // 2)):
        a, b = t0 + k * 2 * 86400, t0 + (k + 1) * 2 * 86400
        seg = [q for q in pts if a - 21600 <= q[0] <= b + 21600]
        if seg: windows.append((a, min(b, now), _outline(seg)))
    with ThreadPoolExecutor(3) as pool:
        for r in pool.map(lambda w: imagery.search(w[0], w[1], geometry=w[2]), windows): found |= {s["id"]: s for s in r}
        rows, unknown, seen = [], 0, set()
        todo = [s for s in found.values() if s["sensor"] == "radar" or (q := interpolate(pts, s["ts"] + 560)) and inside(s, q["lat"], q["lon"])]
        list(pool.map(_settle, [s for s in todo if s["sensor"] == "optical"]))
    for s in sorted(todo, key=lambda s: -s["ts"]):
        p = interpolate(pts, s["ts"])
        if p is None:
            unknown += s["sensor"] == "radar"
            continue
        x = expected(s, p)
        if not inside(s, x["lat"], x["lon"]) or (key := (s["sensor"], s["ts"] // 90)) in seen or (s["sensor"], s["ts"] // 90 - 1) in seen or (s["sensor"], s["ts"] // 90 + 1) in seen: continue
        seen.add(key)
        rows.append({"scene": s["id"], "collection": s["collection"], "sensor": s["sensor"], "ts": s["ts"], "platform": s["platform"], "cloud": s["cloud"], "bands": s.get("bands"), "lat": round(x["lat"], 5), "lon": round(x["lon"], 5),
                     "ais": [round(p["lat"], 5), round(p["lon"], 5)], "err_m": p["err"], "tol_m": x["tol"], "shift_m": x["shift"], "sog": p["sog"], "cog": None if p["cog"] is None else round(p["cog"]),
                     "usable": p["err"] <= 6000, "edge": s["sensor"] == "radar" and edge(s, x["lat"], x["lon"]) < 8000, "why": _known(p)})
    out = {"passes": rows[:40], "unknown": unknown, "remark": remark}
    if len(_passes) >= 12: _passes.clear()
    _passes[mmsi] = (now, days, out, archive, pts)
    return out


def positions(mmsi): return _passes[mmsi][4] if mmsi in _passes else None


def _settle(s):
    try: s["ts"] = imagery.tile_time(s)
    except imagery.Unavailable: s["ts"] += 560          # typical delay between the start of a recording and the picture


def _outline(pts):
    """A light geometry for the catalogue search: the track thinned to at most 40 points."""
    q, out = pts[::max(1, len(pts) // 38)] + pts[-1:], []
    for p in q:
        if not out or metres(p[1], p[2], out[-1][1], out[-1][0]) > 2000: out.append([round(p[2], 3), round(p[1], 3)])
    return {"type": "MultiPoint", "coordinates": out} if len(out) > 1 else {"type": "Point", "coordinates": out[0]}


def _known(p):
    mins = lambda s: f"{s // 60:.0f} min" if s < 7200 else f"{s / 3600:.0f} h"
    if p["before"] is None: return f"Worked back from a report {mins(p['after'])} later"
    if p["after"] is None: return f"Carried forward from a report {mins(p['before'])} earlier"
    return f"Between reports {mins(p['before'])} before and {mins(p['after'])} after"


def evidence(mmsi: int, days: int = 14) -> list[dict]:
    """Stored checks, newest first: [{id, ts, sensor: radar|optical, scene, result: confirmed|absent|unclear|cloud, distance_m, length_m, lat, lon, note}]"""
    since = int(time.time()) - days * 86400
    rows = db.read("SELECT id,ts,sensor,collection,scene,result,distance_m,length_m,lat,lon,note,extra FROM space_checks WHERE mmsi=? AND ts>? ORDER BY ts DESC LIMIT 60", (mmsi, since))
    for r in rows: r |= {"extra": json.loads(r["extra"] or "{}"), "auto": False}
    have = {r["scene"] for r in rows}
    for r in db.read("SELECT id,ts,scene,lat,lon,length length_m,distance_m,note FROM space_objects WHERE mmsi=? AND ts>? AND kind='matched' ORDER BY ts DESC LIMIT 60", (mmsi, since)):
        if r["scene"] not in have: rows.append(r | {"id": f"r{r['id']}", "sensor": "radar", "collection": RADAR, "result": "confirmed", "extra": {}, "auto": True})
    return sorted(rows, key=lambda r: -r["ts"])


# ------------------------------------------------------------------ automatic radar watch
PRIORITY = ["Fujairah anchorage", "Strait of Hormuz", "Laconian Gulf", "Hurd Bank, Malta", "East of Johor", "Kerch Strait", "Gibraltar", "Gotland Basin", "Gulf of Finland and Åland", "Singapore Strait",
            "Dover Strait", "Danish Straits", "Bab el-Mandeb", "Suez Canal", "Malacca Strait", "Taiwan Strait"]
SIDE, OVERLAP = 700, 20                 # pixels per tile (14 km) and shared border
TILES_SCENE, TILES_DAY = 60, 400        # about 1 MB each; acknowledging them costs a few MB of outbound traffic a day
BIG = 100                               # metres, as measured: a true length of roughly 80 m or more nine times in ten
OFFSHORE, NEAR = 3.0, 22000             # NM of open water; metres within which reception is judged


def tiles(scene, area, busy=()) -> list[list[float]]:
    """Boxes over open water, those with most ships first."""
    (s, w, n, e), out = AREAS[area], []
    step = SIDE - OVERLAP
    dy, la = SIDE * PX / 111320, s
    while la < n:
        dx = dy / np.cos(np.radians(la + dy / 2))
        lo = w
        while lo < e:
            grid = [(la + dy * i, lo + dx * j) for i in (.1, .5, .9) for j in (.1, .5, .9)]
            if sum(inside(scene, *q) for q in grid) >= 3 and sum(open_water(*q) >= .5 for q in grid) >= 2:
                out.append([round(float(v), 5) for v in (la, lo, la + dy, lo + dx)])
            lo += dx * step / SIDE
        la += dy * step / SIDE
    n = [sum(b[0] <= la <= b[2] and b[1] <= lo <= b[3] for la, lo in busy) for b in out]
    return [b for _, b in sorted(zip(n, out), key=lambda q: -q[0])][:TILES_SCENE]


GRID = 14               # a tile's coverage is remembered as a grid of 1 km squares


def scan_tile(scene, box) -> tuple[list[dict], int]:
    """(objects, bits of the squares really examined): a scene's outline promises more than its data holds."""
    a = imagery.crop(scene, box, SIDE, SIDE)
    valid, k = (a[0] > 0) & water_mask(box, a.shape[1:], PX), SIDE // GRID
    if valid.mean() < .02: return [], 0
    good = valid.reshape(GRID, k, GRID, k).mean((1, 3)) > .95
    try: return objects(a, box, PX, valid), sum(1 << int(i) for i in np.flatnonzero(good))
    except Cluttered: return [], 0


def examined(lat, lon, boxes) -> bool:
    for s, w, n, e, *bits in boxes:
        if s < lat < n and w < lon < e and bits and bits[0] >> int((n - lat) / (n - s) * GRID) * GRID + int((lon - w) / (e - w) * GRID) & 1: return True
    return False


def match(scene, objs, pic, sizes, boxes) -> dict:
    """Tie objects to the ships we heard. Returns the ships that should be in the picture, {mmsi: expected}."""
    ships = {}
    for m, p in pic.items():
        x = expected(scene, p)
        if m < 900_000_000 and examined(x["lat"], x["lon"], boxes):
            ships[m] = x | {"length": sizes.get(m) or 0, "err": p["err"], "both": p["before"] is not None and p["after"] is not None}
    for m, (i, d) in pair(objs, ships).items(): objs[i] |= {"kind": "matched", "mmsi": m, "distance_m": d}
    return ships


def classify(area, objs, loose) -> None:
    """Give every remaining object a kind. `loose` are ships not matched to anything.

    fixed: a structure. small: no AIS, but too small to be sure of. nocover: no AIS, where we hear too few ships for that to mean anything.
    possible: a ship whose position was uncertain may explain it. unseen: large, offshore, unexplained, where the other large ships around it were heard."""
    s, w, n, e = AREAS[area]
    core = (s + .05, w + .05, n - .05, e - .05)            # ships cross the edge of the area we listen to
    big = [o for o in objs if o["length"] >= BIG and o.get("kind") != "fixed" and in_box(o["lat"], o["lon"], core)]
    for o in objs:
        if o.get("kind"): continue
        near = [q for q in big if q is not o and abs(q["lat"] - o["lat"]) < .21 and metres(o["lat"], o["lon"], q["lat"], q["lon"]) < NEAR]
        heard = sum(q.get("kind") == "matched" for q in near)
        o["heard"], o["near"] = heard, len(near)
        if o["length"] < BIG or o["z"] < 30 or o["n"] < 6: o["kind"] = "small"
        elif not in_box(o["lat"], o["lon"], core): o |= {"kind": "nocover", "note": "No AIS match, but this is at or beyond the edge of the area we listen to"}
        elif open_water(o["lat"], o["lon"]) < OFFSHORE: o |= {"kind": "nocover", "note": "No AIS match, but this is close to land, where AIS is often shadowed and harbours cause false echoes"}
        elif heard < 6 or heard < .85 * len(near):
            o |= {"kind": "nocover", "note": f"No AIS match, but only {heard} of the {len(near)} other large ships within 12 NM were heard, so our reception here is too thin to judge" if near else "No AIS match, and no other large ships nearby to test our reception"}
        elif any(abs(q["lat"] - o["lat"]) < .3 and metres(q["lat"], q["lon"], o["lat"], o["lon"]) < q["tol"] + 2000 for q in loose): o["kind"] = "possible"
        else: o["kind"] = "unseen"


def known_structures(objs, scene):
    """Mark objects standing where unidentified objects stood in at least two earlier passes, and remember those places."""
    if not objs: return
    lo, hi = min(o["lat"] for o in objs) - .01, max(o["lat"] for o in objs) + .01
    fixed = db.read("SELECT id,lat,lon FROM space_fixed WHERE lat BETWEEN ? AND ?", (lo, hi))
    old = db.read("SELECT ts,lat,lon FROM space_objects WHERE ts BETWEEN ? AND ? AND lat BETWEEN ? AND ? AND mmsi IS NULL AND kind!='raw'", (scene["ts"] - 40 * 86400, scene["ts"] - 40000, lo, hi))
    close = lambda o, q, r: abs(o["lat"] - q["lat"]) < .005 and metres(o["lat"], o["lon"], q["lat"], q["lon"]) < r
    for o in objs:
        if o.get("kind") == "matched": continue
        if hit := next((f for f in fixed if close(o, f, _same(o) + 30)), None):
            o["kind"] = "fixed"
            db.write("UPDATE space_fixed SET seen=seen+1,last=max(last,?) WHERE id=?", (scene["ts"], hit["id"]))
        else:
            times = {q["ts"] // 40000 for q in old if close(o, q, _same(o))}
            if len(times) >= 2: _remember(o, scene["ts"], len(times) + 1)


def _same(o) -> float:
    """How close two sightings must be to be one structure. The bright side of a large one changes with the viewing direction."""
    return max(120, .6 * o["length"])


def _remember(o, ts, seen):
    o["kind"] = "fixed"
    db.write("INSERT INTO space_fixed(lat,lon,seen,first,last) VALUES(?,?,?,?,?)", (o["lat"], o["lon"], seen, ts, ts))


def look_back(scene, objs, crops=10):
    """Were these objects already there in earlier passes from the same direction? Marks structures, and sets clear=True where the spot was empty both times."""
    todo = [o for o in objs if o.get("kind") in (None, "unseen") and "clear" not in o]
    side = SIDE * PX / 2
    for _ in range(crops):
        if not todo: return
        c = max(todo[:60], key=lambda o: sum(abs(o["lat"] - q["lat"]) < .05 and abs(o["lon"] - q["lon"]) < .07 for q in todo))        # the densest group first: usually a wind farm
        box, core = around(c["lat"], c["lon"], side), around(c["lat"], c["lon"], side - 400)
        corners = [(box[i], box[j]) for i in (0, 2) for j in (1, 3)]
        old = [s for s in imagery.search(scene["ts"] - 40 * 86400, scene["ts"] - 86400, box=box, optical=False) if s["ascending"] == scene["ascending"] and s["mode"] == scene["mode"] and all(inside(s, *q) for q in corners)]
        # the same time of day means the same orbit, so structures appear in exactly the same place
        old = sorted(old, key=lambda s: (abs((s["ts"] - scene["ts"] + 43200) % 86400 - 43200) > 240, -s["ts"]))[:2]
        past = [(found, [*box, bits]) for found, bits in (scan_tile(s, box) for s in old)]
        for o in [o for o in todo if o is c or in_box(o["lat"], o["lon"], core)]:
            todo.remove(o)
            looked = [found for found, seen in past if examined(o["lat"], o["lon"], [seen])]
            hits = sum(any(metres(o["lat"], o["lon"], q["lat"], q["lon"]) < _same(o) for q in found) for found in looked)
            if hits == 2: _remember(o, scene["ts"], 3)
            else: o["clear"], o["before"] = len(looked) == 2 and not hits, hits > 0


def clusters(objs, reach=9000):
    """Unseen ships close together make one alert."""
    out = []
    for o in sorted(objs, key=lambda o: -o["length"]):
        for g in out:
            if metres(g[0]["lat"], g[0]["lon"], o["lat"], o["lon"]) < reach:
                g.append(o)
                break
        else: out.append([o])
    return out


ORDINARY = "Ordinary explanations: a naval or government ship, which need not transmit; a gap in our receivers; a switched-off or faulty transponder; a barge or structure under tow."


def _history(scene, objs):
    try: look_back(scene, objs)
    except imagery.Unavailable: log.info("earlier passes not available")          # nothing gets clear=True, so nothing is alerted


def finish(row, scene) -> dict:
    """All tiles are in: merge, match, classify and store. Returns what is worth an alert."""
    area, t = row["area"], scene["ts"]
    raw = db.read("SELECT id,lat,lon,length,peak,z,n FROM space_objects WHERE scene=? AND area=? AND kind='raw' ORDER BY n DESC", (scene["id"], area))
    objs = []
    for o in raw:              # tiles overlap
        if not any(abs(q["lat"] - o["lat"]) < .002 and metres(q["lat"], q["lon"], o["lat"], o["lon"]) < 120 for q in objs): objs.append(o)
    objs = tidy(scene, objs)
    pic = picture(AREAS[area], t)
    sizes = {m: ship(m)["length"] for m in pic}
    ships = match(scene, objs, pic, sizes, json.loads(row["tiles"]))
    known_structures(objs, scene)
    _history(scene, [o for o in objs if o["length"] >= BIG])
    got = {o["mmsi"] for o in objs if o.get("kind") == "matched"}
    classify(area, objs, [expected(scene, p) for m, p in pic.items() if m not in got])
    known = {m: x for m, x in ships.items() if x["length"] >= 80 and x["err"] < 350}
    missing = [m for m, x in known.items() if m not in got and x["length"] >= 150 and x["both"] and open_water(x["lat"], x["lon"]) >= 2]
    stats = {"objects": len(objs), "ships": len(ships), "matched": len(got), "large": len(known), "large_found": sum(m in got for m in known)}
    lonely = [o for o in objs if o["kind"] == "unseen"]
    if len(lonely) > 12:       # that many at once is a hole in reception, not a fleet
        for o in lonely: o |= {"kind": "nocover", "note": "Many ships here had no AIS at once, which points to our reception"}
    _history(scene, lonely)              # wind farms may have used up the first round
    for o in lonely:
        if o["kind"] == "unseen" and sum(q["kind"] == "fixed" and metres(o["lat"], o["lon"], q["lat"], q["lon"]) < 2500 for q in objs) >= 3:
            o |= {"kind": "possible", "note": "No AIS match, but it lies among fixed structures such as a wind farm: probably a substation, or a vessel working there"}
        elif o["kind"] == "unseen" and not o.get("clear"):
            o |= {"kind": "possible", "note": "No AIS match, but something was at this spot in an earlier pass too: perhaps a structure, or a ship at anchor" if o.get("before") else "No AIS match, but earlier passes were not available to rule out a structure"}
    groups = clusters([o for o in lonely if o["kind"] == "unseen"])[:4]
    stats |= {k: sum(o["kind"] == k for o in objs) for k in ("unseen", "possible", "nocover", "small", "fixed")}
    with_ids = [(o["kind"], o.get("mmsi"), o.get("distance_m"), _say(o), o["id"]) for o in objs]
    db.write("UPDATE space_objects SET kind=?,mmsi=?,distance_m=?,note=? WHERE id=?", with_ids, many=True)
    db.write("DELETE FROM space_objects WHERE scene=? AND area=? AND kind='raw'", (scene["id"], area))
    absent = []
    if stats["large_found"] >= .7 * stats["large"]:                 # if many are missing, positions in the whole area are disturbed
        for m in missing[:3]:
            try: v = check(m, dict(scene))
            except imagery.Unavailable: continue
            if v["result"] == "absent": absent.append((m, v))
    db.write("UPDATE space_scenes SET status='done',stats=?,meta=NULL,tiles=NULL WHERE scene=? AND area=?", (json.dumps(stats), scene["id"], area))
    return {"groups": groups, "absent": absent, "stats": stats}


def _say(o):
    return o.get("note") or {"matched": "Matches a ship we heard", "fixed": "The same object stood here in earlier passes: a platform, turbine or other structure",
            "small": "No AIS match. Too small or faint to draw conclusions: many small craft need not transmit",
            "possible": "No direct match, but a ship whose position was uncertain at the time may explain it",
            "unseen": f"No AIS we received explains this object. {o.get('heard')} of the {o.get('near')} other large ships within 12 NM were heard"}[o["kind"]]


def announce(area, scene, found):
    """Event loop only."""
    for g in found["groups"]:
        o, n = g[0], len(g)
        size = f"about {o['length']} m long" if n == 1 else f"up to about {o['length']} m long"
        fleet.engine.raise_event("unseen", 2, f"{'A ship' if n == 1 else f'{n} ships'} {size} on radar in {area}, with no AIS we received", o["lat"], o["lon"],
                                 {"scene": scene["id"], "taken": scene["ts"], "length_m": [max(20, o["length"] - LENGTH_90), o["length"] + LENGTH_90], "shore_nm": shore_nm(o["lat"], o["lon"]), "positions": [[q["lat"], q["lon"], q["length"]] for q in g[:10]],
                                  "heard_nearby": f"{o['heard']} of {o['near']} other large ships within 12 NM", "note": ORDINARY}, name="Unidentified ship" if n == 1 else f"{n} unidentified ships")
    for m, v in found["absent"]: raise_absent(m, v)


def allowed() -> bool:
    """Leave room in the day's download and in the month's outbound traffic."""
    used = db.read("SELECT coalesce(sum(done),0) n FROM space_scenes WHERE made>?", (int(time.time()) - 86400,))[0]["n"]
    return used < TILES_DAY and db.get("egress:" + time.strftime("%Y-%m"), 0) < .75 * settings.egress_budget_gb * 1e9


def next_scene() -> tuple[dict, dict] | None:
    """An interrupted scan first, then the newest unscanned pass over the most important area."""
    now = int(time.time())
    r = db.read("SELECT * FROM space_scenes WHERE status='scanning' ORDER BY made LIMIT 1")
    if r:
        if r[0]["tries"] < 5: return r[0], json.loads(r[0]["meta"])
        db.write("UPDATE space_scenes SET status='failed',meta=NULL WHERE scene=? AND area=?", (r[0]["scene"], r[0]["area"]))
        db.write("DELETE FROM space_objects WHERE scene=? AND area=? AND kind='raw'", (r[0]["scene"], r[0]["area"]))
    have = {(q["scene"], q["area"]) for q in db.read("SELECT scene,area FROM space_scenes WHERE ts>?", (now - 4 * 86400,))}
    for area in PRIORITY:
        # reports either side of the pass must be stored before ships can be placed at its time
        for s in imagery.search(now - 2 * 86400, now - 4500, box=AREAS[area], optical=False):
            if s["mode"] == "IW" and (s["id"], area) not in have: return start(s, area), s
    return None


def start(scene, area) -> dict:
    busy = [(p["lat"], p["lon"]) for p in picture(AREAS[area], scene["ts"]).values()]
    s, w, n, e = AREAS[area]
    busy += [(r["lat"], r["lon"]) for r in db.read("SELECT lat,lon FROM space_objects WHERE ts>? AND lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? AND kind!='fixed' LIMIT 3000", (scene["ts"] - 20 * 86400, s, n, w, e))]
    t = tiles(scene, area, busy)
    db.write("DELETE FROM space_objects WHERE scene=? AND area=?", (scene["id"], area))
    row = {"scene": scene["id"], "area": area, "tiles": json.dumps(t), "done": 0, "tries": 0}
    db.write("INSERT OR REPLACE INTO space_scenes(scene,area,ts,status,tiles,meta,made) VALUES(?,?,?,?,?,?,?)", (scene["id"], area, scene["ts"], "scanning" if t else "empty", row["tiles"], json.dumps(scene), int(time.time())))
    return row


def scan_next(row, scene) -> None:
    """One tile: fetch, find, store."""
    c = time.thread_time()
    boxes = json.loads(row["tiles"])
    objs, seen = scan_tile(scene, boxes[row["done"]])
    boxes[row["done"]] = boxes[row["done"]][:4] + [seen]
    row["tiles"] = json.dumps(boxes)
    if objs: db.write("INSERT INTO space_objects(scene,area,ts,lat,lon,length,peak,z,n,kind) VALUES(?,?,?,?,?,?,?,?,?,'raw')", [(scene["id"], row["area"], scene["ts"], *(o[k] for k in ("lat", "lon", "length", "peak", "z", "n"))) for o in objs], many=True)
    row["done"] += 1
    db.write("UPDATE space_scenes SET done=?,tiles=?,cpu=cpu+? WHERE scene=? AND area=?", (row["done"], row["tiles"], round(time.thread_time() - c, 3), scene["id"], row["area"]))


async def scan(row, scene, pause=2.0) -> dict:
    n = len(json.loads(row["tiles"]))
    while row["done"] < n:
        try: await asyncio.to_thread(scan_next, row, scene)
        except imagery.Unavailable:
            await db.awrite("UPDATE space_scenes SET tries=tries+1 WHERE scene=? AND area=?", (scene["id"], row["area"]))
            raise
        await asyncio.sleep(pause)
    found = await asyncio.to_thread(finish, row, scene) if n else {"groups": [], "absent": [], "stats": {}}
    announce(row["area"], scene, found)
    log.info("radar scan of %s: %s", row["area"], found["stats"])
    return found


def prune():
    now = int(time.time())
    db.write("DELETE FROM space_objects WHERE ts<?", (now - 45 * 86400,))
    db.write("DELETE FROM space_scenes WHERE ts<?", (now - 45 * 86400,))
    db.write("DELETE FROM space_checks WHERE ts<?", (now - settings.alert_days * 86400,))
    db.write("DELETE FROM space_fixed WHERE last<?", (now - 120 * 86400,))


async def watch():
    """Scan each new radar pass over the areas we analyse, one tile at a time."""
    await asyncio.sleep(420)
    while True:
        wait = 1800
        try:
            await asyncio.to_thread(prune)
            while await asyncio.to_thread(allowed) and (job := await asyncio.to_thread(next_scene)): await scan(*job)
        except imagery.Unavailable as e: log.info("radar watch paused: %s", e)
        except Exception:
            log.exception("radar watch failed")
            wait = 3600
        await asyncio.sleep(wait)
