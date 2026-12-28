"""Vessel, alert, zone, watchlist, analytics and system endpoints."""

import asyncio
import csv
import io
import json
import logging
import threading
import time
from collections import Counter
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from pydantic import BaseModel, Field

from api.auth import current, need
from api.reply import Route
from config import settings
from database import audit, db
from fleet import BUCKET, fleet, norm, unpack
from ontology.geo import in_box, nearest_port, shore_nm
from ingestion import openwaters
from ontology.models import ALERT_TYPES, AREAS, NAV, TYPES, Vessel, flag_of, valid_imo, vessel_type

log = logging.getLogger("api")
router = APIRouter(route_class=Route, dependencies=[Depends(current)])
Mmsi = Annotated[int, Path(ge=1, le=999_999_999)]
RowId = Annotated[int, Path(ge=1, le=2**53)]
Lat, Lon = Annotated[float, Query(ge=-90, le=90, allow_inf_nan=False)], Annotated[float, Query(ge=-540, le=540, allow_inf_nan=False)]
Moment = Annotated[int, Query(ge=0, le=2**33)]
_lon = lambda x: (x + 180) % 360 - 180 if abs(x) > 180 else x          # a map panned past the date line


def cached(seconds):
    """Share one answer between everyone asking within a few seconds, computed by one thread."""
    def wrap(fn):
        lock, box = threading.Lock(), [0, None]

        def call():
            with lock:
                if box[1] is None or time.monotonic() - box[0] >= seconds: box[:] = time.monotonic(), fn()
                return box[1]
        call.clear = lambda: box.__setitem__(1, None)
        return call
    return wrap


# ------------------------------------------------------------------ vessels
def brief(v):
    return {"mmsi": v.mmsi, "name": v.name, "imo": v.imo or None, "callsign": v.callsign, "flag": flag_of(v.mmsi), "type": TYPES[v.type],
            "length": v.length or None, "beam": v.beam or None, "draught": v.draught or None, "dest": v.dest, "eta": v.eta, "klass": v.klass,
            "lat": v.lat, "lon": v.lon, "sog": v.sog, "cog": v.cog, "hdg": v.hdg, "nav": NAV.get(v.nav), "ts": v.ts, "risk": v.risk,
            "listed": v.listing is not None, "watched": v.mmsi in fleet.watch}


def from_remote(r: dict) -> Vessel:
    v = Vessel(r["mmsi"])
    for k in ("name", "imo", "callsign", "length", "beam", "draught", "dest", "eta", "klass", "lat", "lon", "sog", "cog", "hdg", "nav", "ts", "first_seen", "via"): setattr(v, k, r[k])
    v.type, v.static_ts = vessel_type(r["code"]), r["ts"] if r["code"] or r["imo"] else 0
    fleet.rescore(v)
    return v


def remote(fn, *a):
    """Global lookups are a bonus: when they fail, answer from what we hold."""
    if not settings.live_feeds: return None
    try: return fn(*a)
    except Exception as e:
        log.info("global lookup failed: %s", e)
        return None


def stored(r: dict) -> Vessel:
    v = Vessel(r["mmsi"])
    for k in Vessel.PERSIST: setattr(v, k, r[k])
    fleet.rescore(v)
    return v


def find(mmsi: int, latest=False) -> Vessel:
    """From memory if fresh, else from the global network, else from our database."""
    v = fleet.v.get(mmsi)
    if v is None or (latest and time.time() - v.ts > 240):
        far = remote(openwaters.lookup, mmsi)
        if far and (v is None or far["ts"] > v.ts): v = from_remote(far)
        elif v is None:
            r = db.read("SELECT * FROM vessels WHERE mmsi=?", (mmsi,))
            if not r: raise HTTPException(404, "No vessel with that MMSI has been seen")
            v = stored(r[0])
        weigh(v)
    return v


def weigh(v):
    """Score one ship from the alerts that still count."""
    e, g = {}, {}
    for r in fleet.read_events(v.mmsi): e[r["type"]], g[r["type"]] = max(r["t"], e.get(r["type"], 0)), max(r["s"] or 1, g.get(r["type"], 0))
    v.events, v.grade = e, g
    return fleet.rescore(v)


def box_of(s, w, n, e): return (s, -180, n, 180) if e - w >= 360 else (s, _lon(w), n, _lon(e))


@router.get("/live")
def live(s: Lat = -90, w: Lon = -180, n: Lat = 90, e: Lon = 180, since: Moment = 0):
    """Binary: u32 server time, u32 count, then 20-byte records (see fleet.LIVE)."""
    return Response(fleet.snapshot(box_of(s, w, n, e), since), media_type="application/octet-stream", headers={"Cache-Control": "no-store"})


@router.get("/names")
def names(s: Lat, w: Lon, n: Lat, e: Lon):
    out, box = {}, box_of(s, w, n, e)
    for v in fleet.live():
        if v.name and in_box(v.lat, v.lon, box):
            out[v.mmsi] = v.name
            if len(out) >= 1500: break
    return out


def search(q: str, limit=20):
    k = norm(q)
    if len(k) < 2: return []
    hits = []
    for v in list(fleet.v.values()):
        nme = norm(v.name)
        if k in nme or k == norm(v.callsign) or str(v.mmsi).startswith(k) or (v.imo and str(v.imo).startswith(k.removeprefix("IMO"))) and k.removeprefix("IMO").isdigit():
            hits.append((0 if nme == k or k in (str(v.mmsi), str(v.imo)) else 1 if nme.startswith(k) else 2, -v.risk, nme, v))
    hits.sort(key=lambda h: h[:3])
    out = [brief(h[3]) for h in hits[:limit]]
    have = {o["mmsi"] for o in out}
    if len(out) < limit:
        for r in remote(openwaters.search, q.strip()) or []:
            if r["mmsi"] not in have and len(out) < limit: out.append(brief(from_remote(r))); have.add(r["mmsi"])
        num = int(k.removeprefix("IMO")) if k.removeprefix("IMO").isdecimal() and len(k) < 13 else -1
        for r in db.read("SELECT * FROM vessels WHERE instr(upper(name),?) OR mmsi=? OR imo=? LIMIT ?", (q.strip().upper(), num, num, limit)):
            if r["mmsi"] not in have and r["mmsi"] not in fleet.v and len(out) < limit: out.append(brief(stored(r)))
    return out


@router.get("/search")
def search_ep(q: str = Query(max_length=60)): return search(q)


SORTS = {"risk", "name", "ts", "sog", "length", "type", "flag"}


def select(q="", type="", flag="", min_risk=0, listed=False, watched=False, nav=None, min_sog=None, max_sog=None, box=None, dest="", sort="risk", desc=True):
    k, fl, ty, de = norm(q), flag.upper(), type, norm(dest)
    out = []
    for v in list(fleet.live()):
        if (min_risk and v.risk < min_risk) or (listed and not v.listing) or (watched and v.mmsi not in fleet.watch) or (ty and TYPES[v.type] != ty): continue
        if (fl and flag_of(v.mmsi) != fl) or (nav is not None and v.nav != nav) or (de and de not in norm(v.dest)): continue
        if (min_sog is not None and (v.sog is None or v.sog < min_sog)) or (max_sog is not None and (v.sog is None or v.sog > max_sog)): continue
        if (box and not in_box(v.lat, v.lon, box)) or (k and k not in norm(v.name) and k not in str(v.mmsi) and k not in str(v.imo)): continue
        out.append(v)
    key = {"flag": lambda v: flag_of(v.mmsi), "type": lambda v: TYPES[v.type]}.get(sort, lambda v: getattr(v, sort) or (0 if sort != "name" else ""))
    out.sort(key=key, reverse=desc)
    return out


def _params(q: str = Query("", max_length=60), type: str = "", flag: str = Query("", max_length=2), min_risk: int = 0, listed: bool = False, watched: bool = False, dest: str = Query("", max_length=60), sort: str = "risk", desc: bool = True):
    if sort not in SORTS: raise HTTPException(422, "Unknown sort column")
    return dict(q=q, type=type, flag=flag, min_risk=min_risk, listed=listed, watched=watched, dest=dest, sort=sort, desc=desc)


@router.get("/vessels")
def vessels(p: dict = Depends(_params), limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)):
    r = select(**p)
    return {"total": len(r), "items": [brief(v) for v in r[offset:offset + limit]]}


def _cell(x):
    """Broadcast text is untrusted: stop spreadsheets from evaluating it as a formula."""
    return "'" + x if isinstance(x, str) and x[:1] in ("=", "+", "-", "@", "\t", "\r") else x


def _csv(rows, name):
    """Rows are taken one at a time, so a generator keeps twenty thousand of them out of memory."""
    f, w = io.StringIO(), None
    for r in rows:
        if w is None: w = csv.writer(f); w.writerow(r)
        w.writerow([_cell(x) for x in r.values()])
    return Response(f.getvalue(), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="{name}"'})


@router.get("/vessels.csv")
def vessels_csv(p: dict = Depends(_params)):
    return _csv((brief(v) for v in select(**p)[:20000]), "vessels.csv")


def dossier(mmsi: int) -> dict:
    v = find(mmsi, latest=True)
    far = remote(openwaters.lookup, mmsi)
    m, factors = fleet.rescore(v)
    d = brief(v) | {"first_seen": min(x for x in (v.first_seen, far and far["first_seen"], int(time.time())) if x), "built": far and far["built"], "source": v.via, "analysed": mmsi in fleet.v, "imo_valid": valid_imo(v.imo) if v.imo else None, "factors": factors,
                    "listing": m and {k: m[k] for k in ("name", "aliases", "risk", "datasets", "flag", "url", "match", "imo", "mmsi", "records")},
                    "alerts": [_alert(a) for a in db.read("SELECT * FROM alerts WHERE mmsi=? OR mmsi2=? ORDER BY ts DESC LIMIT 25", (mmsi, mmsi))],
                    "identity": db.read("SELECT ts,field,old,new FROM identity WHERE mmsi=? ORDER BY ts DESC LIMIT 25", (mmsi,)),
                    "notes": db.read("SELECT id,ts,user,body FROM notes WHERE mmsi=? ORDER BY ts DESC LIMIT 100", (mmsi,))}
    if v.lat is not None: d |= {"shore_nm": shore_nm(v.lat, v.lon), "port": nearest_port(v.lat, v.lon)}
    return d


@router.get("/vessels/{mmsi}")
def vessel(mmsi: Mmsi): return dossier(mmsi)


@router.get("/vessels/{mmsi}/track")
def track(mmsi: Mmsi, hours: float = Query(24, gt=0, le=24 * 60, allow_inf_nan=False), format: Literal["json", "csv", "geojson"] = "json", local: bool = False):
    """local: only positions we hold, for views that open many ships at once and must not use up the network's lookup allowance."""
    now = time.time()
    pts = (fleet.track if local else fleet.full_track)(mmsi, now - hours * 3600, now)
    if format == "csv":
        return _csv([dict(zip(("time", "lat", "lon", "sog", "cog"), (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(p[0])), *p[1:]))) for p in pts], f"track-{mmsi}.csv")
    if format == "geojson":
        g = {"type": "Feature", "properties": {"mmsi": mmsi, "times": [p[0] for p in pts]}, "geometry": {"type": "LineString", "coordinates": [[p[2], p[1]] for p in pts]}}
        return Response(json.dumps(g), media_type="application/geo+json", headers={"Content-Disposition": f'attachment; filename="track-{mmsi}.geojson"'})
    return {"points": pts}


class Note(BaseModel):
    body: str = Field(min_length=1, max_length=4000)


@router.post("/vessels/{mmsi}/notes")
def add_note(mmsi: Mmsi, p: Note, u=Depends(need("analyst"))):
    find(mmsi)
    db.write("INSERT INTO notes(mmsi,ts,user,body) VALUES(?,?,?,?)", (mmsi, int(time.time()), u["name"], p.body))
    return {"ok": True}


# ------------------------------------------------------------------ replay
@router.get("/replay")
def replay(s: Lat, w: Lon, n: Lat, e: Lon, start: Moment, end: Moment):
    """Tracks inside a box for a window: [[mmsi, type, [ts, lat, lon, ...]], ...]"""
    if not 0 < end - start <= 24 * 3600: raise HTTPException(422, "Window must be 24 hours or less")
    if n - s > 45 or (e - w) % 360 > 70: raise HTTPException(422, "Zoom in: the replay area is too large")
    if not _replaying.acquire(timeout=20): raise HTTPException(503, "Another replay is being prepared, try again in a moment")
    try: return _replay(box_of(s, w, n, e), start, end)
    finally: _replaying.release()


_replaying = threading.Lock()        # a day of world traffic is up to half a million rows: one at a time


def _replay(box, start, end):
    acc: dict[int, bytearray] = {}
    for m, data in db.stream("SELECT mmsi,data FROM tracks WHERE bucket BETWEEN ? AND ?", (start // BUCKET, end // BUCKET)):
        p = next(unpack(data[:16]))
        if in_box(p[1], p[2], box): acc.setdefault(m, bytearray()).extend(data)
    for v in list(fleet.v.values()):
        if (b := v.buf) and in_box(v.lat, v.lon, box): acc.setdefault(v.mmsi, bytearray()).extend(bytes(b))
    vs = sorted(acc.items(), key=lambda x: -len(x[1]))
    total, vs = len(vs), vs[:3000]
    step = max(1, sum(len(b) // 16 for _, b in vs) // 60000 + 1)
    out = []
    for m, b in vs:
        pts = [p for p in unpack(bytes(b)) if start <= p[0] <= end]
        pts = pts[::step] + ([pts[-1]] if len(pts) > 1 and step > 1 else [])
        if pts:
            v = fleet.v.get(m)
            out.append([m, v.type if v else 0, [x for p in pts for x in (p[0], round(p[1], 4), round(p[2], 4))]])
    return {"vessels": out, "total": total}


# ------------------------------------------------------------------ alerts
def _alert(a):
    return a | {"details": json.loads(a["details"] or "{}"), "label": ALERT_TYPES.get(a["type"], a["type"]), "flag": flag_of(a["mmsi"] or 0)}


def alerts_query(status="open", type="", min_severity=0, q="", since=0, limit=100, offset=0, after=0):
    c, a = ["severity>=?", "ts>=?", "id>?"], [min_severity, since, after]
    if status: c.append("status=?"); a.append(status)
    if type: c.append("type=?"); a.append(type)
    if q: c.append("(instr(upper(name),upper(?)) OR instr(mmsi,?) OR instr(upper(title),upper(?)))"); a += [q] * 3
    where = " AND ".join(c)
    return {"total": db.read(f"SELECT count(*) n FROM alerts WHERE {where}", a)[0]["n"],
            "items": [_alert(x) for x in db.read(f"SELECT * FROM alerts WHERE {where} ORDER BY ts DESC LIMIT ? OFFSET ?", (*a, limit, offset))]}


@router.get("/alerts")
def alerts(status: Literal["", "open", "ack", "closed"] = "open", type: str = "", min_severity: int = Query(0, ge=0, le=4), q: str = Query("", max_length=60), since: Moment = 0,
           limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0, le=10**6), after: int = Query(0, ge=0, le=2**62)):
    """`after` returns alerts recorded later than that id. A gap is dated when the ship fell silent, so `since` alone would miss it."""
    return alerts_query(status, type, min_severity, q, since, limit, offset, after)


@router.get("/alerts.csv")
def alerts_csv(status: str = "", type: str = ""):
    rows = alerts_query(status, type, limit=10000)["items"]
    return _csv((r | {"details": json.dumps(r["details"])} for r in rows), "alerts.csv")


@router.get("/alerts/{i}")
def alert(i: RowId):
    r = db.read("SELECT * FROM alerts WHERE id=?", (i,))
    if not r: raise HTTPException(404, "No such alert")
    return _alert(r[0]) | {"notes": db.read("SELECT ts,user,body FROM notes WHERE alert_id=? ORDER BY ts", (i,))}


class Triage(BaseModel):
    status: Literal["open", "ack", "closed"] | None = None
    disposition: Literal["confirmed", "benign", "false_positive", ""] | None = None
    note: str = Field("", max_length=4000)


@router.post("/alerts/{i}")
def triage(i: RowId, p: Triage, u=Depends(need("analyst"))):
    a, now = alert(i), int(time.time())
    db.write("UPDATE alerts SET status=?,assignee=?,disposition=?,updated=? WHERE id=?",
             (p.status or a["status"], u["name"], a["disposition"] if p.disposition is None else p.disposition, now, i))
    if p.note: db.write("INSERT INTO notes(alert_id,ts,user,body) VALUES(?,?,?,?)", (i, now, u["name"], p.note))
    if p.disposition is not None:      # benign and false alerts stop counting towards risk
        for m in (a["mmsi"], a["mmsi2"]):
            if m and (v := fleet.v.get(m)): weigh(v)
    pulse.clear()
    audit(u["name"], "alert_triage", f"#{i} {p.status or ''} {p.disposition or ''}")
    return alert(i)


# ------------------------------------------------------------------ zones and watchlist
class Zone(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    ring: list[tuple[Annotated[float, Field(ge=-180, le=180, allow_inf_nan=False)], Annotated[float, Field(ge=-90, le=90, allow_inf_nan=False)]]] = Field(min_length=3, max_length=200)
    on_enter: bool = True
    on_exit: bool = False
    types: list[str] = []
    listed_only: bool = False
    severity: int = Field(2, ge=1, le=4)


@router.get("/zones")
def zones(): return [{k: v for k, v in z.items() if k not in ("box", "typeset")} for z in fleet.engine.zones]


@router.post("/zones")
async def add_zone(p: Zone, u=Depends(need("analyst"))):
    if len(fleet.engine.zones) >= 50: raise HTTPException(400, "50 zones is the limit")
    await db.awrite("INSERT INTO zones(name,ring,on_enter,on_exit,types,listed_only,severity,created_by,ts) VALUES(?,?,?,?,?,?,?,?,?)",
                    (p.name, json.dumps(p.ring), p.on_enter, p.on_exit, ",".join(t for t in p.types if t in TYPES), p.listed_only, p.severity, u["name"], int(time.time())))
    fleet.engine.load_zones(await db.aread("SELECT * FROM zones")); await asyncio.to_thread(audit, u["name"], "zone_added", p.name)
    return zones()


@router.delete("/zones/{i}")
async def del_zone(i: RowId, u=Depends(need("analyst"))):
    await db.awrite("DELETE FROM zones WHERE id=?", (i,))
    fleet.engine.load_zones(await db.aread("SELECT * FROM zones")); await asyncio.to_thread(audit, u["name"], "zone_removed", i)
    return zones()


class Watch(BaseModel):
    label: str = Field("", max_length=200)


@router.put("/watch/{mmsi}")
async def watch(mmsi: Mmsi, p: Watch, u=Depends(need("analyst"))):
    await asyncio.to_thread(find, mmsi)
    await db.awrite("INSERT OR REPLACE INTO watch VALUES(?,?,?,?)", (mmsi, p.label, u["name"], int(time.time())))
    fleet.watch[mmsi] = p.label; fleet.watch_changed.set()
    return {"ok": True}


@router.delete("/watch/{mmsi}")
async def unwatch(mmsi: Mmsi, u=Depends(need("analyst"))):
    await db.awrite("DELETE FROM watch WHERE mmsi=?", (mmsi,)); fleet.watch.pop(mmsi, None); fleet.watch_changed.set()
    return {"ok": True}


# ------------------------------------------------------------------ analytics, layers, system
@router.get("/analytics")
def analytics(hours: int = Query(72, ge=6, le=24 * 30)):
    t0 = int(time.time()) - hours * 3600
    series = {}
    keys = (*AREAS, "world")
    for r in db.read(f"SELECT key,ts,n FROM stats WHERE key IN ({','.join('?' * len(keys))}) AND ts>=? ORDER BY ts", (*keys, t0)): series.setdefault(r["key"], []).append([r["ts"], r["n"]])
    vs = fleet.live()
    count = lambda key: Counter(key(v) for v in vs).most_common()
    return {"regions": fleet.regions(), "series": series, "types": count(lambda v: TYPES[v.type]), "flags": count(lambda v: flag_of(v.mmsi))[:15],
            "risk": [sum(1 for v in vs if a <= v.risk < b) for a, b in ((0, 20), (20, 50), (50, 70), (70, 101))],
            "alerts": db.read("SELECT type,count(*) n FROM alerts WHERE ts>=? GROUP BY 1 ORDER BY 2 DESC", (t0,))}


@router.get("/layers/hazards")
def hazards(): return fleet.hazards


@router.get("/layers/areas")
def areas(): return [{"name": k, "box": b} for k, b in AREAS.items()]


@router.get("/layers/listed")
def listed():
    """MMSIs on the sanctions or shadow-fleet lists, for marking ships the server does not track itself."""
    return [m for m, i in fleet.l_mmsi.items() if any(t in ("sanction", "mare.shadow") for t in fleet.listings[i]["risk"].split(";"))]


@router.get("/layers/interference")
def interference(): return fleet.engine.interference()


@cached(5)
def pulse():
    r = db.read("SELECT (SELECT count(*) FROM alerts WHERE status='open') n,(SELECT max(id) FROM alerts) last,(SELECT count(*) FROM alerts WHERE status='open' AND severity>=3) high")[0]
    vs = fleet.live()
    used = db.get("egress:" + time.strftime("%Y-%m"), 0)
    return {"now": int(time.time()), "connected": fleet.connected, "lag": int(time.time()) - fleet.last_msg if fleet.last_msg else None, "down": [k for k, s in fleet.sources.items() if not s["up"]],
            "vessels": len(vs), "active": sum(1 for v in vs if time.time() - v.ts < 3600), "listed": sum(1 for v in vs if v.risk >= 50), "open": r["n"], "high": r["high"], "last": r["last"] or 0,
            "slow": used > settings.egress_budget_gb * .8e9}


router.add_api_route("/pulse", lambda: pulse(), name="pulse")


@router.get("/overview")
def overview_ep(): return overview()


@cached(15)
def overview():
    """Compact numbers for the command view. Severity counts and hourly bins cover the last 24 hours, oldest bin first,
    without alerts that turned out to have an ordinary explanation."""
    now = int(time.time())
    t0, sev, bins = now - 86400, {str(i): 0 for i in range(1, 5)}, [0] * 24
    for r in db.read("SELECT severity s,(ts-?)/3600 h,count(*) n FROM alerts WHERE ts>=? AND coalesce(disposition,'') NOT IN ('false_positive','benign','explained','unverified') GROUP BY 1,2", (t0, t0)):
        sev[str(min(4, max(1, r["s"] or 1)))] += r["n"]; bins[min(23, r["h"])] += r["n"]
    hist = {}
    keys = (*AREAS, "world", "high_risk")
    for r in db.read(f"SELECT key,ts,n FROM stats WHERE key IN ({','.join('?' * len(keys))}) AND ts>=? ORDER BY ts", (*keys, now - 7 * 86400)): hist.setdefault(r["key"], []).append((r["ts"], r["n"]))
    areas = []
    for k, r in fleet.regions().items():
        past = sorted(n for t, n in hist.get(k, ()) if t < now - 7200)
        usual = past[len(past) // 2] if len(past) >= 24 else None             # a day of history before anything is called normal
        areas.append({"name": k, "total": r["total"], "high_risk": r["listed"], "usual": usual, "change": round(r["total"] / usual - 1, 2) if usual and usual >= 10 else None})
    vs = fleet.live()
    line = lambda k: [n for t, n in hist.get(k, ()) if t >= t0]
    return {"now": now, "ships": len(vs), "active": sum(1 for v in vs if now - v.ts < 3600), "by_type": dict(Counter(TYPES[v.type] for v in vs).most_common()),
            "high_risk": sum(1 for v in vs if v.risk >= 50), "alerts_by_severity": sev, "alerts_series": bins, "ships_series": line("world"), "risk_series": line("high_risk"),
            "areas": areas, "feeds": {k: {"up": s["up"], "last": s["last"] or None, "error": s["error"]} for k, s in list(fleet.sources.items())}, "satellite": _last_scan()}


def _last_scan():
    """The newest finished satellite pass over an analysed area, or None."""
    r = db.read("SELECT area,ts,made FROM space_scenes WHERE status='done' ORDER BY made DESC LIMIT 1")
    return r[0] if r else None


@router.get("/system")
def system(u=Depends(need("admin"))):
    import os, resource, sys
    size = sum(os.path.getsize(settings.db_path + s) for s in ("", "-wal") if os.path.exists(settings.db_path + s))
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    disk = os.statvfs(os.path.dirname(settings.db_path))
    return {"feeds": fleet.sources, "contact": bool(settings.ais_contact), "started": int(fleet.started),
            "db_bytes": size, "peak_rss": rss, "disk_free": disk.f_bavail * disk.f_frsize, "tracked": len(fleet.v), "listings": len(fleet.listings),
            "listings_updated": db.get("listings_ts"), "egress_bytes": db.get("egress:" + time.strftime("%Y-%m"), 0), "egress_budget": settings.egress_budget_gb * 1e9,
            "ai_today": db.get("ai:" + time.strftime("%Y-%m-%d"), 0), "ai_limit": settings.analyst_daily_limit, "ai_model": settings.analyst_model,
            "track_days": settings.track_days, "oldest_track": (db.read("SELECT min(bucket) b FROM tracks")[0]["b"] or 0) * BUCKET}


@router.get("/audit")
def audit_log(u=Depends(need("admin"))): return db.read("SELECT ts,user,action,detail FROM audit ORDER BY id DESC LIMIT 200")
