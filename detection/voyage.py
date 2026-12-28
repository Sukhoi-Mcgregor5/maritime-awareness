"""Port calls, loading state, cargo, fuel and crew estimates, route checks.

Ships broadcast almost none of this. A port call is read from the ship's track, loading from the draught its crew types in,
and the rest from its size. Every fact says how it was reached."""

import asyncio
import logging
import re
import threading
import time
from calendar import timegm
from collections import Counter
from functools import lru_cache
from math import atan2, cos, degrees, hypot, radians

from config import settings
from database import db
from fleet import BUCKET, fleet, unpack
from ingestion import openwaters, weather
from ontology import ports, searoute, ships
from ontology.geo import nm, shore_nm
from ontology.models import TYPES, Vessel, flag_of, valid_imo, vessel_type

log = logging.getLogger("voyage")
db.ensure("""
CREATE TABLE IF NOT EXISTS stops(mmsi INTEGER, arrived INTEGER, left INTEGER, lat REAL, lon REAL, kind TEXT, port TEXT, code TEXT, away REAL, n INTEGER, gap INTEGER, PRIMARY KEY(mmsi,arrived)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS stops_left ON stops(left);
CREATE TABLE IF NOT EXISTS voyage_log(mmsi INTEGER, field TEXT, ts INTEGER, value, old_heard INTEGER, lat REAL, lon REAL, PRIMARY KEY(mmsi,field,ts)) WITHOUT ROWID;
""")
HOUR = 3600
STAY = 2 * HOUR         # shorter pauses are locks, pilots and traffic, not calls
STAY_NM = .5            # a ship at anchor swings on its chain within about this distance
BERTH_NM = .015         # position scatter (standard deviation) below this means tied up. Of ships reporting "moored" 84% are below it, of those "at anchor" 6%


# ------------------------------------------------------------------ stops from tracks
class Tracker:
    """Reads stored positions once, in time order, and keeps one small record per ship. Runs in a worker thread only."""

    def __init__(self):
        self.open: dict[int, list] = {}     # mmsi -> [lat0, lon0, first, last, n, mean x, mean y, sum of squares, longest silence, reported status]
        self.last: dict[int, tuple] = {}    # mmsi -> (ts, lat, lon)
        self.way: dict[int, list] = {}      # mmsi -> [destination, NM away when first seen, nearest NM, ts, lat, lon at nearest]
        self.mark = 0                       # first bucket not yet read

    def load(self):
        s = db.get("voyage_state")
        if s: self.mark, self.open, self.last, self.way = s["mark"], *({int(k): v for k, v in s[f].items()} for f in ("open", "last", "way"))

    def save(self, now):
        self.last = {m: p for m, p in self.last.items() if now - p[0] < 3 * 86400}
        self.way = {m: w for m, w in self.way.items() if m in self.last}
        for m in [m for m, s in self.open.items() if now - s[3] > 5 * 86400]: self._close(m, [])
        db.set("voyage_state", {"mark": self.mark, "open": {m: [round(x, 4) for x in s] for m, s in self.open.items()}, "last": {m: p for m, p in self.last.items() if m not in self.open}, "way": self.way})

    def run(self, upto=None):
        """Reads everything stored since last time. Returns the number of stops closed."""
        first = db.read("SELECT min(bucket) b FROM tracks")[0]["b"]
        if first is None: return 0
        end, closed = upto or int(time.time()) // BUCKET - 2, 0     # the newest buckets are still being written
        b = max(self.mark, first)
        types = {r["mmsi"]: (r["type"], r["length"] or 0) for r in db.read("SELECT mmsi,type,length FROM vessels")}
        while b <= end:
            t0 = time.monotonic()
            rows, out = db.read("SELECT mmsi,data FROM tracks WHERE bucket BETWEEN ? AND ?", (b, min(end, b + 3))), []
            by: dict[int, bytes] = {}
            for r in rows: by[r["mmsi"]] = by.get(r["mmsi"], b"") + r["data"]
            for m, blob in by.items():
                t, length = types.get(m, (0, 0))
                if t in (1, 2) or t in (0, 10) and length >= 80:
                    for p in sorted(unpack(blob)): self.step(m, p, out)
            if out: db.write("INSERT OR REPLACE INTO stops VALUES(?,?,?,?,?,?,?,?,?,?,?)", out, many=True)
            closed += len(out)
            b = self.mark = min(end, b + 3) + 1
            time.sleep(min(1, time.monotonic() - t0))       # leaves half the processor to the live picture
        for m, s in self.open.items():
            v = fleet.v.get(m)
            if v and v.nav in (1, 5): s[9] = v.nav
        return closed

    def step(self, m, p, out):
        ts, lat, lon, sog, _ = p
        q, s = self.last.get(m), self.open.get(m)
        if q and ts <= q[0]: return
        self.last[m] = (ts, lat, lon)
        if s:
            x, y = (lon - s[1]) * 60 * cos(radians(lat)), (lat - s[0]) * 60
            off, dt = hypot(x - s[5], y - s[6]), ts - s[3]
            if off < STAY_NM and not ((sog or 0) > 2.5 and off > .12) and dt < 3 * 86400:
                s[4] += 1
                dx, dy = x - s[5], y - s[6]
                s[5] += dx / s[4]; s[6] += dy / s[4]; s[7] += dx * (x - s[5]) + dy * (y - s[6])
                s[3], s[8] = ts, max(s[8], dt)
                return
            self._close(m, out)
        if (sog if sog is not None else 9) < 1 or q and ts - q[0] > 900 and nm(q[1], q[2], lat, lon) / ((ts - q[0]) / HOUR) < .3:
            self.open[m] = [lat, lon, ts, ts, 1, 0.0, 0.0, 0.0, 0, 0]
        elif (sog or 0) > 5: self._progress(m, ts, lat, lon)

    def _close(self, m, out):
        if r := describe(self.open.pop(m)): out.append((m, r["arrived"], r["left"], r["lat"], r["lon"], r["kind"], r["port"], r["code"], r["away"], r["n"], r["gap"]))

    def _progress(self, m, ts, lat, lon):
        """Remembers the closest a ship has come to its stated destination, to notice when it turns away."""
        v = fleet.v.get(m)
        if not v or v.length < 120 or not v.dest: return
        d = ports.parse(v.dest, lat, lon)
        if d["kind"] != "port" or d["confidence"] != "high": self.way.pop(m, None); return
        away, w = nm(lat, lon, d["port"].lat, d["port"].lon), self.way.get(m)
        if not w or w[0] != d["port"].name: self.way[m] = [d["port"].name, round(away), round(away), ts, lat, lon]
        elif away < w[2]: w[2:] = [round(away, 1), ts, lat, lon]


def describe(s, now=None) -> dict | None:
    """What a stationary period was: at a berth, at anchor off a port, or stopped at sea. None when too short to say."""
    first, last, n = s[2], s[3], s[4]
    if last - first < STAY or n < 3: return None
    lat, lon = round(s[0] + s[6] / 60, 4), round(s[1] + s[5] / 60 / max(.05, cos(radians(s[0]))), 4)
    scatter, shore = (s[7] / n) ** .5, shore_nm(lat, lon)
    hit = ports.near(lat, lon, 25 if shore < 12 else 15)
    port, away = hit or (None, None)
    tied = scatter < BERTH_NM and not (s[9] == 1 and scatter > .006) or s[9] == 5 and scatter < .05
    if tied and hit and away <= 15 and shore <= (3 if s[9] == 5 else 1): kind = "berth"
    elif hit and shore < 12: kind = "anchorage"
    else: kind = "offshore"
    return {"arrived": int(first), "left": int(last), "lat": lat, "lon": lon, "kind": kind, "port": port.name if port else "", "code": port.code if port else "", "away": away, "n": int(n), "gap": int(s[8]), "scatter": round(scatter, 3)}


tracker = Tracker()


# ------------------------------------------------------------------ what crews type: draught and destination, kept as a history
_known: dict[int, list] = {}        # mmsi -> [draught, destination, last heard]


def poll(vs):
    """Records changes of draught and destination. AIS overwrites both, so without this the past is lost."""
    if not _known:
        for f, i in (("draught", 0), ("dest", 1)):
            for r in db.read("SELECT mmsi,value,max(ts) ts FROM voyage_log WHERE field=? GROUP BY mmsi", (f,)): _known.setdefault(r["mmsi"], [None, None, r["ts"]])[i] = r["value"]
    rows = []
    for v in vs:
        if v.type not in (1, 2) or not v.static_ts or not (v.imo or v.length >= 100): continue
        k = _known.setdefault(v.mmsi, [None, None, 0])
        for i, f in enumerate(("draught", "dest")):
            x = getattr(v, f)
            if x and x != k[i]: rows.append((v.mmsi, f, v.static_ts, x, k[2] if k[i] is not None else None, v.lat, v.lon)); k[i] = x
        k[2] = v.static_ts
    if rows: db.write("INSERT OR IGNORE INTO voyage_log VALUES(?,?,?,?,?,?,?)", rows, many=True)
    return len(rows)


def purge(now):
    db.write("DELETE FROM stops WHERE left<? OR kind!='berth' AND left<?", (now - 400 * 86400, now - 180 * 86400))
    db.write("DELETE FROM stops WHERE left<? AND mmsi IN (SELECT mmsi FROM vessels WHERE coalesce(imo,0)=0)", (now - 60 * 86400,))     # river barges and bunker boats stop many times a day
    db.write("DELETE FROM voyage_log WHERE field='dest' AND ts<? OR ts<?", (now - 90 * 86400, now - 400 * 86400))


# ------------------------------------------------------------------ one ship
def find(mmsi) -> Vessel | None:
    if v := fleet.v.get(mmsi): return v
    if r := db.read("SELECT * FROM vessels WHERE mmsi=?", (mmsi,)):
        v = Vessel(mmsi)
        for k in Vessel.PERSIST: setattr(v, k, r[0][k] if r[0][k] is not None else getattr(v, k))
        return v
    if far := remote(mmsi):
        v = Vessel(mmsi)
        for k in ("name", "imo", "length", "beam", "draught", "dest", "eta", "klass", "lat", "lon", "sog", "cog", "nav", "ts"): setattr(v, k, far[k])
        v.type, v.static_ts = vessel_type(far["code"]), far["ts"]
        return v


def remote(mmsi):
    """The network's own record of the ship: the only place we see the full AIS type code. Shares the vessel file's cached lookup."""
    if not settings.live_feeds: return None
    try: return openwaters.lookup(mmsi)
    except Exception as e:
        log.info("lookup failed: %s", type(e).__name__)
        return None


def shapes(v) -> list[tuple[str, float, list, dict]]:
    """[(kind, likelihood, reasons, hull)] for the kinds of ship this could be."""
    if ships.inland(v.type, v.imo, v.length, v.beam, v.draught, flag_of(v.mmsi)): return []
    return [(k, p, why, ships.hull(k, v.length, v.beam, v.draught or 0)) for k, p, why in ships.kinds(v.type, v.length, v.beam, v.draught or 0, v.sog or 0, v.name)]


def sane(pts) -> list:
    """A track without positions no merchant ship could have reached (over 40 kn): GPS interference throws ships hundreds of miles and back."""
    if len(pts) < 3: return pts
    ok = lambda a, b: nm(a[1], a[2], b[1], b[2]) <= 40 * max(b[0] - a[0], 120) / HOUR + .5
    runs = [[pts[0]]]
    for p in pts[1:]:
        home = next((x for x in runs if ok(x[-1], p)), None)          # back to where it was before the jump, or a new place
        if home is None: runs.append([p])
        else: home.append(p)
    return max(runs, key=len)


def stops_of(mmsi, since=0) -> list[dict]:
    """Stored stops plus the one in progress, with short interruptions at the same place joined."""
    rows = db.read("SELECT * FROM stops WHERE mmsi=? AND left>? ORDER BY arrived", (mmsi, since))
    s = tracker.open.get(mmsi)
    if s and (now := describe(s)): rows.append(now | {"left": None, "seen": now["left"]})
    out = []
    for r in rows:
        p = out[-1] if out else None
        if p and p["left"] and p["kind"] == r["kind"] and p["port"] == r["port"] and (r["port"] or nm(p["lat"], p["lon"], r["lat"], r["lon"]) < 5) and r["arrived"] - p["left"] < 12 * HOUR:
            p.update(left=r["left"], seen=r.get("seen"), n=p["n"] + r["n"], gap=max(p["gap"], r["gap"], r["arrived"] - p["left"]), moves=p.get("moves", 0) + 1)
        else: out.append(dict(r))
    return out


def calls_of(v, days=400) -> tuple[list[dict], list[list]]:
    """(port calls and other stops with draught in and out, draught history [[ts, metres]])."""
    log_ = db.read("SELECT ts,value FROM voyage_log WHERE mmsi=? AND field='draught' ORDER BY ts", (v.mmsi,))
    at = lambda t: next((r["value"] for r in reversed(log_) if r["ts"] <= t), None)
    stops, big = stops_of(v.mmsi, int(time.time()) - days * 86400), max(.3, .03 * (v.length * .05))
    met = db.read("SELECT ts,mmsi,mmsi2,details,ended FROM alerts WHERE type='sts' AND (mmsi=? OR mmsi2=?) AND coalesce(disposition,'')!='false_positive'", (v.mmsi, v.mmsi))
    jumped = [r["ts"] for r in db.read("SELECT ts FROM alerts WHERE type='jump' AND mmsi=?", (v.mmsi,))]
    out = []
    for i, s in enumerate(stops):
        end = s["left"]
        after = min(end + 12 * HOUR, stops[i + 1]["arrived"] if i + 1 < len(stops) else 1e12) if end else None       # crews often update the draught hours after sailing
        d_in, d_out = at(s["arrived"]), at(after) if after and (v.static_ts > end or any(r["ts"] > end for r in log_)) else None
        diff = d_out - d_in if d_in and d_out else 0
        action = "loaded" if diff >= big else "unloaded" if diff <= -big else "unknown"
        kind = s["kind"]
        pair = next((a for a in met if s["arrived"] - HOUR < a["ts"] < (end or 1e12) + HOUR), None)
        if pair and kind != "berth": kind = "meeting"
        where = s["port"] or "Open sea"
        name = {"berth": where, "anchorage": f"Anchorage off {where}", "offshore": f"Stopped at sea{f', near {where}' if s['port'] else ''}", "meeting": f"Stopped, with another ship alongside for part of it{f', off {where}' if s['port'] else ' at sea'}"}[kind]
        out.append({"port": name, "lat": s["lat"], "lon": s["lon"], "arrived": s["arrived"], "left": end, "draught_in": d_in, "draught_out": d_out, "action": action, "source": "track", "kind": kind, "code": s["code"], "place": s["port"],
                    "other": (pair["mmsi2"] if pair["mmsi"] == v.mmsi else pair["mmsi"]) if pair else None, "gap_h": round(s["gap"] / HOUR, 1), "doubt": (doubt := any(s["arrived"] - 12 * HOUR < t < (end or 1e12) + 12 * HOUR for t in jumped)), "moves": s.get("moves", 0),
                    "why": f"Stayed within half a mile for {((end or s['seen']) - s['arrived']) / HOUR:.0f} h" + (", hardly moving, as a moored ship does" if kind == "berth" else "")
                           + (f". Not heard for {s['gap'] / HOUR:.0f} h of that" if s["gap"] > 6 * HOUR else "") + (". Its positions jumped within 12 h of this stop, probably from GPS interference, so the place may be wrong" if doubt else "")})
    return out, [[r["ts"], r["value"]] for r in log_]


def fact(key, group, label, value=None, low=None, high=None, unit="", basis="estimated", confidence="medium", why="", **more):
    return {"key": key, "group": group, "label": label, "value": value, "low": low, "high": high, "unit": unit, "basis": basis, "confidence": confidence, "why": why, **more}


def first_up(s): return s[:1].upper() + s[1:]


def tidy(x):
    """Two significant figures: more would claim precision these estimates do not have."""
    if not x: return 0
    k = 10 ** max(0, len(str(int(abs(x)))) - 2)
    return round(x, 1) if x < 10 else round(x / k) * k


def facts_of(v, calls) -> tuple[list[dict], dict | None]:
    """(facts, ship drawing data)"""
    unknown = [fact("manifest", "Cargo", "Exact cargo and owner", "Not broadcast", basis="unknown", why="Only the bill of lading or the cargo manifest says. Customs records or a commercial cargo-tracking service would be needed."),
               fact("bunkers", "Fuel", "Fuel left in the tanks", "Not broadcast", basis="unknown", why="Ships do not report it. The bunker delivery notes and the ship's daily noon reports would be needed."),
               fact("crew_list", "Crew", "Names and exact number", "Not broadcast", basis="unknown", why="The crew list is given to port authorities on arrival and is not public.")]
    if v.type not in (1, 2): return [fact("type", "Ship", "Kind of ship", TYPES[v.type].capitalize(), basis="reported", why="Cargo, fuel and crew estimates cover cargo ships and tankers only.")] + unknown, None
    if ships.inland(v.type, v.imo, v.length, v.beam, v.draught, flag_of(v.mmsi)):
        return [fact("type", "Ship", "Kind of ship", "River barge", basis="inferred", why="No IMO number, a river state's flag and a hull that fits inland locks. Sea-ship formulas do not apply, so no weights are estimated.")] + unknown, None
    if work := ships.work_boat(v.name, v.dest, v.length): return [fact("type", "Ship", "Kind of ship", "Work vessel, probably", basis="inferred", confidence="low", why=f"AIS says {TYPES[v.type]}, but {work}. Cargo-ship formulas do not fit such vessels, so no weights are estimated.")] + unknown, None
    opts = shapes(v)
    if not opts: return [fact("type", "Ship", "Kind of ship", TYPES[v.type].capitalize(), basis="reported", why="The ship has not broadcast a usable length and beam, so nothing can be estimated from its size.")] + unknown, None
    kind, p, why, h = opts[0]
    sure = p >= .6
    pool = [o for o in opts if o[1] >= .25] or opts[:1]
    span = lambda f: (lambda xs: (min(x[0] for x in xs), xs[0][1], max(x[2] for x in xs)))([f(o[3]) for o in pool])
    dw, disp, dwt = span(lambda h: h["deadweight"]), span(lambda h: h["displacement"]), h["deadweight"][1]
    band = "low" if v.length / v.beam > 9 else "high" if p >= .85 and v.length >= 120 else "medium" if sure else "low"
    out = [fact("type", "Ship", "Kind of ship", ships.KIND[kind] if sure else ("Tanker" if v.type == 2 else "Cargo ship") + ", kind unclear", basis="inferred", confidence=band,
                why=f"AIS only says {TYPES[v.type]}. " + (". ".join(why) + "." if why else "Judged from length, beam and draught."), options=[{"label": ships.KIND[k], "share": q} for k, q, _, _ in opts]),
           fact("size", "Ship", "Size class", first_up(ships.size_name(kind, dwt)) if sure else "Unclear", basis="inferred", confidence=band, why="Named after the estimated deadweight." if sure else "The kind of ship is unclear, and size names differ by kind."),
           fact("deadweight", "Ship", "Most it can carry (deadweight)", tidy(dw[1]), tidy(dw[0]), tidy(dw[2]), "tonnes", confidence="medium" if sure and band != "low" else "low", why=f"From {v.length:g} m length and {v.beam:g} m beam, using published dimensions of similar ships. Includes fuel, water and stores." + (" This hull is unusually long and narrow, like a river-sea ship, so the figures fit it badly." if band == "low" and v.length / v.beam > 9 else "")),
           fact("displacement", "Ship", "Weight of the ship when full", tidy(disp[1]), tidy(disp[0]), tidy(disp[2]), "tonnes", confidence="medium" if sure else "low", why=f"The water the hull would push aside at {h['draught'][1]:.1f} m draught with a fullness (block coefficient) of {h['cb']:.2f}.")]
    T, state = v.draught or 0, None
    drawing = {"length": v.length, "beam": v.beam, "draught": T or None, "design": [round(x, 1) for x in h["draught"]], "kind": kind if sure else "bulk" if v.type == 1 else "tanker"}
    if not T or T < .2 * h["draught"][1] or T > 1.6 * h["typical"]:
        out += [fact("loading", "Cargo", "Loading", "Unknown", basis="unknown", why="No usable draught has been broadcast." if not T else f"The reported draught of {T:g} m does not fit a ship this size.")]
    else:
        ld = [ships.load(o[3], v.length, T) for o in pool]
        state = ld[0]["state"]
        word = {"laden": "Laden", "part": "Part laden", "ballast": "In ballast (empty)", "light": "Lightly loaded"}[state]
        drawing |= {"state": state, "ballast": round(sum(ships.empty(h, v.length)) / 2, 1)}
        shallow, deep = ships.empty(h, v.length)
        agree = len({x["state"] for x in ld}) == 1
        old = time.time() - v.static_ts > 2 * 86400
        out.append(fact("loading", "Cargo", "Loading", word, basis="inferred", confidence="high" if agree and sure and (state == "laden" and T > .97 * h["draught"][1] or state == "ballast" and shallow <= T <= deep) and not old else "medium" if agree and not old and T >= .85 * shallow else "low",
                        why=f"The crew reports a draught of {T:g} m. A full ship this size draws about {h['draught'][0]:.1f} to {h['draught'][2]:.1f} m" + (f" and an empty one about {shallow:.1f} to {deep:.1f} m" if kind not in ("container", "vehicle") else "") + (f". That is less than a ship this size needs to keep its propeller under water, so the figure is probably wrong" if T < .85 * shallow else "") + ". Crews set the draught by hand and sometimes forget to change it."))
        lo, mid, hi = min(x["cargo"][0] for x in ld), ld[0]["cargo"][1], max(x["cargo"][2] for x in ld)
        out.append(fact("cargo_weight", "Cargo", "Cargo on board", tidy(mid), tidy(lo), tidy(hi), "tonnes", confidence="low" if not sure or state in ("light", "part") else "medium", scale=tidy(dw[2]),
                        why="Weight of water the hull pushes aside at this draught, less the empty ship, fuel, water and stores" + (". The low end allows for ballast water still on board." if state in ("part", "light") else ".")
                            + (" At this draught a ship normally carries only ballast water." if state == "ballast" else "")))
    out.append(cargo_kind(v, kind if sure else None, opts, dwt, state, calls, "medium" if state and out[-2]["confidence"] == "high" else "low" if not state or out[-2]["confidence"] == "low" else "medium"))
    if code := (remote(v.mmsi) or {}).get("code"):
        cat = code % 10 if code // 10 in (7, 8) else 0
        if 1 <= cat <= 4: out.append(fact("hazard", "Cargo", "Declared as dangerous cargo", f"Category {'XYZ'[cat - 1] if cat < 4 else 'OS'}", basis="reported", confidence="medium", why="The AIS ship type marks dangerous goods, harmful substances or marine pollutants. X is the most harmful, OS the least. Crews set it by hand."))
        elif code // 10 in (7, 8): out.append(fact("hazard", "Cargo", "Declared as dangerous cargo", "Not declared", basis="reported", confidence="low", why=f"AIS ship type {code} carries no hazard mark. Many crews never set it, so this does not rule it out."))
    out += fuel(v, h, kind, T, calls, "medium" if sure else "low", pool)
    lo, hi, note = ships.crew(kind, dwt)
    if len(pool) > 1: lo, hi = min(ships.crew(o[0], dwt)[0] for o in pool), max(ships.crew(o[0], dwt)[1] for o in pool)
    out.append(fact("crew", "Crew", "Crew on board", None, lo, hi, "people", confidence="medium", why=note + ".", scale=30))
    return out + unknown, drawing


def cargo_kind(v, kind, opts, dwt, state, calls, trust="medium"):
    """Ranked guesses at what is on board, each with its reasons. Never stated as fact."""
    if state == "ballast": return fact("cargo_kind", "Cargo", "Likely cargo", "Probably none", basis="inferred", confidence=trust, why="The draught matches a ship sailing empty, with ballast water only.", options=[])
    score, why = Counter(), {}

    def add(label, points, reason): score[label] += points; why.setdefault(label, []).append(reason)
    for k, p, _, h in opts:
        for i, label in enumerate(next(ls for top, ls in ships.TRADES[k] if h["deadweight"][1] <= top)): add(label, p * (3, 1.6, 1, .8)[i], f"Usual for this size of {ships.KIND[k].lower()}")
    last = next((c for c in reversed(calls) if c["kind"] == "berth" and c["left"]), None)
    if last:
        if (x := ships.EXPORTS.get(last["code"])) and last["action"] != "unloaded":
            label = next((l for l in score if x in l), x)
            add(label, 3, f"Last berthed at {last['place']}, known for exporting {x}")
        q = ports.by_code(last["code"]) if last["code"] else None
        fac = {"o": ("crude", "fuel oil", "products"), "g": ("LNG",), "c": ("containers",)}
        for f in q.fac if q else "":
            for l in [l for l in score if any(w in l for w in fac.get(f, ()))]: add(l, .5, f"{last['place']} has a terminal for {ports.FACILITY[f]}")
    top = score.most_common(4)
    total = sum(score.values())
    options = [{"label": first_up(l), "likelihood": "likely" if s / total >= .5 else "possible" if s / total >= .2 else "less likely", "why": "; ".join(dict.fromkeys(why[l]))} for l, s in top]
    return fact("cargo_kind", "Cargo", "Likely cargo", options[0]["label"], basis="inferred", confidence="medium" if options[0]["likelihood"] == "likely" else "low", options=options,
                why="A guess from the kind of ship, its size and where it last loaded. The ship does not broadcast its cargo.")


def fuel(v, h, kind, T, calls, confidence, pool):
    out, gas = [], kind == "gas" and v.length >= 265
    speed = v.sog or 0
    if b := ships.burn(h, speed, T):
        bs = [ships.burn(o[3], speed, T) for o in pool]
        out.append(fact("burn", "Fuel", "Burning now", tidy(b[1]), tidy(min(x[0] for x in bs)), tidy(max(x[2] for x in bs)), "tonnes a day", confidence=confidence, scale=tidy(max(ships.burn(h, 25, T)[2], b[2])),
                        why=f"The average engine for this type and size, at {speed:g} kn. Power rises with the cube of speed. Method of the Fourth IMO Greenhouse Gas Study."))
    else:
        b = ships.idle(h)
        out.append(fact("burn", "Fuel", "Burning now", tidy(b[1]), tidy(b[0]), tidy(b[2]), "tonnes a day", confidence="low", why="Not making way: generators and boilers only."))
    last = next((c for c in reversed(calls) if c["kind"] == "berth"), None)
    if last and not last["left"]:
        return out + [fact("used", "Fuel", "Used since the last port", "In port", basis="inferred", confidence="medium", why=f"At a berth in {last['place']} now.")]
    now = time.time()
    since = max(last["left"] if last else 0, now - settings.track_days * 86400)
    raw = fleet.track(v.mmsi, since, now); pts = sane(raw)
    if len(pts) < 5: return out + [fact("used", "Fuel", "Used since the last port", "Unknown", basis="unknown", why="Too few positions have been stored to add up a voyage.")]
    total, miles, silent = [0, 0, 0], 0.0, 0
    for a, c in zip(pts, pts[1:]):
        days, d = (c[0] - a[0]) / 86400, nm(a[1], a[2], c[1], c[2])
        if c[0] - a[0] > 6 * HOUR: silent += c[0] - a[0]
        miles += d
        x = ships.burn(h, min(28, d / max(days * 24, .01)), T) or ships.idle(h)
        for i in range(3): total[i] += x[i] * days
    start = f"since leaving {last['place']}" if last else "since the first position we hold: the last port call was not seen"
    span = f"{miles:,.0f} NM in {(pts[-1][0] - pts[0][0]) / 86400:.1f} days, {start}"
    label = "Used since the last port" if last else "Used while tracked"
    ef = ships.CO2["lng" if gas else "oil"]
    more = (f" {len(raw) - len(pts)} positions it could not have reached were left out." if len(raw) > len(pts) else "") + (f" No positions for {silent / HOUR:.0f} h of that; a straight line was assumed." if silent else "")
    return out + [fact("used", "Fuel", label, tidy(total[1]), tidy(total[0]), tidy(total[2]), "tonnes", confidence="low" if silent or not last else confidence, why=f"Daily burn added up along the track: {span}.{more}"),
                  fact("co2", "Fuel", "CO2 from that fuel", tidy(total[1] * ef), tidy(total[0] * ef), tidy(total[2] * ef), "tonnes", confidence="low" if silent or not last else confidence, why=f"{ef} t of CO2 per tonne of {'LNG' if gas else 'fuel oil'} (IMO).")]


# ------------------------------------------------------------------ destination
def eta_time(text, now=None) -> int | None:
    """'MM-DD HH:MM' in UTC, as AIS sends it with no year -> the nearest such moment. Unset or impossible dates give None."""
    m = re.search(r"(\d\d)-(\d\d)[ T](\d\d):(\d\d)", text or "")
    if not m: return None
    now, best = now or time.time(), None
    for y in (time.gmtime(now).tm_year + i for i in (-1, 0, 1)):
        try: t = timegm(time.strptime(f"{y}-{m[0].replace('T', ' ')}", "%Y-%m-%d %H:%M"))
        except ValueError: continue
        if best is None or abs(t - now) < abs(best - now): best = t
    return best


TYPICAL = {"tanker": 11.5, "bulk": 11.4, "container": 14.5, "general": 9.5, "gas": 14, "vehicle": 14}      # average speed at sea, Fourth IMO GHG Study table 35, rounded


def pace(v, kind=None) -> tuple[float, str]:
    """(speed to plan with, where it came from)"""
    pts = [p[3] for p in fleet.track(v.mmsi, v.ts - 12 * HOUR, v.ts + 1) if p[3] and p[3] >= 5] if v.ts else []
    if (v.sog or 0) >= 5:
        return (round(sum(pts) / len(pts), 1), "its average over the last 12 hours under way") if len(pts) >= 3 else (v.sog, "its speed now")
    return TYPICAL.get(kind, 11.5), "a typical speed for such ships, as it is not under way"


def destination(v, calls) -> dict | None:
    if not v.dest: return None
    d, now = ports.parse(v.dest, v.lat, v.lon), int(time.time())
    p, said = d["port"], eta_time(v.eta, now)
    out = {"raw": v.dest, "port": p and p.name, "code": p and p.code, "lat": p and p.lat, "lon": p and p.lon, "kind": d["kind"], "confidence": d["confidence"], "origin": d["origin"], "distance_nm": None, "eta_reported": said,
           "eta_estimated": None, "eta_low": None, "eta_high": None, "speed": None, "progress": None, "via": [], "path": [], "arrived": False, "basis": None, "note": d["note"]}
    if said and (said < now - 86400 or said > now + 60 * 86400): out["eta_stale"] = True          # AIS sends no year: months ahead is an old date, not a plan
    if not p or v.lat is None or d["confidence"] == "low": return out
    direct = nm(v.lat, v.lon, p.lat, p.lon)
    if direct < 30 and calls and calls[-1]["kind"] == "berth" and not calls[-1]["left"]: return out | {"arrived": True, "distance_nm": round(direct), "progress": 1, "note": f"At a berth in {calls[-1]['place']}, in or next to its destination"}
    if (direct < 15 or direct < 30 and v.nav == 5) and (v.sog or 0) < 3:
        out.pop("eta_stale", None)
        return out | {"arrived": True, "distance_nm": round(direct), "progress": 1, "note": "At or just off its destination"}
    if ships.inland(v.type, v.imo, v.length, v.beam, v.draught, flag_of(v.mmsi)): return out | {"distance_nm": round(direct), "basis": "straight", "note": "Straight-line distance: river routes are not worked out"}
    opts = shapes(v)
    size = (v.length, v.beam, v.draught or 0) if v.length else None
    way = searoute.route(v.lat, v.lon, p.lat, p.lon, size)
    far = way["nm"] if way else round(direct)
    speed, source = pace(v, opts[0][0] if opts else None)
    hours = far / speed
    out |= {"distance_nm": far, "basis": "sea" if way else "straight", "via": way["via"] if way else [], "path": way["path"] if way else [], "speed": round(speed, 1), "eta_estimated": int(v.ts + hours * HOUR), "eta_low": int(v.ts + hours * .9 * HOUR), "eta_high": int(v.ts + hours * 1.15 * HOUR + 3 * HOUR)}
    notes = [d["note"]] if d["note"] else []
    notes.append((f"Shortest way by sea{', through ' + ' and '.join(way['via']) if way['via'] else ''}, about 10% either way" if way else "Straight line: the true way by sea is longer") + f". Time worked out from {source}")
    if said and out.get("eta_stale"): notes.append("The arrival date the crew entered is old or was never set")
    elif said:
        need = far / max(1, (said - v.ts) / HOUR)
        if said <= v.ts or need > 1.5 * max(speed, 12) and hours - (said - v.ts) / HOUR > 6: notes.append("The crew's arrival time cannot be met at any likely speed, so it is probably out of date")
    last = next((c for c in reversed(calls) if c["kind"] == "berth" and c["left"]), None)
    if last and last["code"] == p.code: notes.append("It left this port itself, so the crew has probably not entered the next one yet")
    elif last:
        pts = sane(fleet.track(v.mmsi, last["left"], now))
        gone = sum(nm(a[1], a[2], b[1], b[2]) for a, b in zip(pts, pts[1:]))
        if gone + far > 0: out["progress"], out["from"] = round(gone / (gone + far), 3), last["place"]
    return out | {"note": ". ".join(notes)}


_cache: dict[int, tuple] = {}


def summary(mmsi: int) -> dict:
    """{"calls": [{port, lat, lon, arrived, left, draught_in, draught_out, action: loaded|unloaded|unknown, source}],
    "facts": [{key, label, value, low, high, unit, basis: reported|estimated|inferred|unknown, confidence: low|medium|high, why}],
    "destination": {raw, port, lat, lon, distance_nm, eta_reported, eta_estimated, note} | None}

    Newest call first. They also hold `kind`: berth, anchorage, offshore or meeting. Only berth is a port call in the strict sense.
    Facts add `group`, and sometimes `options` (ranked guesses) and `scale`. "ship" is what the drawing needs, "draughts" the reported history."""
    v, now = find(mmsi), time.time()
    if v is None: return {"calls": [], "facts": [], "destination": None, "draughts": [], "ship": None}
    stamp = (v.ts, v.static_ts, tracker.mark)
    if (c := _cache.get(mmsi)) and c[0] == stamp and now - c[1] < 300: return c[2]
    calls, draughts = calls_of(v)
    facts, drawing = facts_of(v, calls)
    out = {"calls": calls[::-1], "facts": facts, "destination": destination(v, calls), "draughts": draughts, "ship": drawing, "since": history_start(), "tracked": bool(calls) or mmsi in tracker.last}
    if len(_cache) > 300: _cache.clear()
    _cache[mmsi] = (stamp, now, out)
    return out


@lru_cache(1)
def _start(hour):
    r = db.read("SELECT (SELECT min(ts) FROM voyage_log) d,(SELECT min(arrived) FROM stops) s")[0]
    return {"draughts": r["d"], "calls": r["s"]}


def history_start(): return _start(int(time.time()) // HOUR)


# ------------------------------------------------------------------ alerts: both need several things to be true at once
def _bearing(a, b): return degrees(atan2((b[1] - a[1] + 540) % 360 * cos(radians(a[0])) - 180 * cos(radians(a[0])), b[0] - a[0])) % 360


def turned(now) -> list[dict]:
    """Ships that came well towards their stated destination, then turned round and kept going away, still broadcasting it.

    Only the U-turn is reported. A ship merely off the shortest way is usually avoiding weather, traffic lanes, fees or shallow water."""
    out = []
    for m, w in list(tracker.way.items()):
        v, p = fleet.v.get(m), tracker.last.get(m)
        if not v or not p or v.type not in (1, 2) or v.length < 120 or now - p[0] > 6 * HOUR or p[0] - w[3] < 3 * HOUR or (v.sog or 0) < 8 or v.static_ts < w[3] + HOUR: continue
        d = ports.parse(v.dest, p[1], p[2])
        if d["kind"] != "port" or d["confidence"] != "high" or d["port"].name != w[0]: continue
        to = d["port"]
        if w[1] - w[2] < 60 or w[2] < 50 or nm(p[1], p[2], to.lat, to.lon) - w[2] < 40: continue
        if db.read("SELECT 1 FROM stops WHERE mmsi=? AND left>? LIMIT 1", (m, w[3] - 12 * HOUR)) or m in tracker.open: continue       # it called or waited somewhere, so it may simply not have changed its destination
        pts = fleet.track(m, w[3] - 6 * HOUR, now)
        before, after = [q for q in pts if q[0] < w[3] - HOUR], [q for q in pts if q[0] > w[3]]
        if not before or len(after) < 6: continue
        turn = abs((_bearing(before[0][1:3], w[4:6]) - _bearing(w[4:6], after[-1][1:3]) + 180) % 360 - 180)
        if turn < 120: continue
        size = (v.length, v.beam, v.draught or 0)       # rounding a cape also adds distance in a straight line, so confirm along the water
        a, b = searoute.route(w[4], w[5], to.lat, to.lon, size), searoute.route(p[1], p[2], to.lat, to.lon, size)
        if not a or not b or b["nm"] - a["nm"] < 40: continue
        sky = [x for x in weather.series(w[4], w[5], min(7, int((now - w[3]) // 86400) + 1), 2) if w[3] - 6 * HOUR < x["ts"] < w[3] + 24 * HOUR]
        if any((x["wave_m"] or 0) >= 5 or (x["wind_kn"] or 0) >= 40 for x in sky): continue
        out.append({"mmsi": m, "severity": 1, "at": (w[4], w[5]), "key": int(w[3]), "title": f"Turned round {w[2]:,.0f} NM short of {to.name}, its stated destination",
                    "details": {"destination": to.name, "turned": int(w[3]), "nearest_nm": round(w[2]), "sea_distance_now_nm": b["nm"], "course_change": round(turn), "weather_checked": bool(sky),
                                "note": "Often a change of orders that the crew has not entered yet. " + ("No severe weather was forecast where it turned." if sky else "The weather at the turn could not be checked.")}})
    return out


def _unseen_port(pts) -> bool:
    """Whether any silence in a track was long enough to reach a port and come back at 15 kn."""
    return any(b[0] - a[0] > 12 * HOUR or b[0] - a[0] > 2 * HOUR and (ports.near(a[1], a[2], (b[0] - a[0]) / HOUR * 7.5) or ports.near(b[1], b[2], (b[0] - a[0]) / HOUR * 7.5)) for a, b in zip(pts, pts[1:]))


def moved(now) -> list[dict]:
    """Draught changes that only a cargo transfer at sea explains: large, repeated, with an offshore stop between and no port call seen or missed."""
    out = []
    for r in db.read("SELECT mmsi,ts,value,old_heard FROM voyage_log WHERE field='draught' AND ts>? AND old_heard IS NOT NULL", (now - 5 * 86400,)):
        m, v, k = r["mmsi"], fleet.v.get(r["mmsi"]), _known.get(r["mmsi"])
        if not v or not k or k[0] != r["value"] or k[2] - r["ts"] < 3 * HOUR or v.klass != "A" or not valid_imo(v.imo) or v.length < 150: continue
        old = db.read("SELECT ts,value FROM voyage_log WHERE mmsi=? AND field='draught' AND ts<? ORDER BY ts DESC LIMIT 1", (m, r["ts"]))
        opts = shapes(v)
        if not old or not opts or opts[0][0] not in ("tanker", "bulk", "gas"): continue
        old, h = old[0], opts[0][3]
        Td, diff = h["draught"][1], r["value"] - old["value"]
        if abs(diff) < max(1.5, .12 * Td) or not all(.25 * Td < x < 1.2 * Td for x in (old["value"], r["value"])): continue
        stops = stops_of(m)
        port = [s for s in stops if s["kind"] != "offshore" and s["arrived"] < r["ts"]]
        called = max((s["left"] or r["ts"] for s in port), default=0)
        if called >= old["ts"] or not called and r["ts"] - old["ts"] < 7 * 86400: continue           # the old figure may already have been wrong
        at = next((s for s in reversed(stops) if s["kind"] == "offshore" and s["arrived"] > old["ts"] and s["arrived"] < r["ts"] < (s["left"] or now) + 48 * HOUR and (s["left"] or s["seen"]) - s["arrived"] >= 3 * HOUR and shore_nm(s["lat"], s["lon"]) >= 6), None)
        if not at: continue
        pts = fleet.track(m, max(old["ts"], called), r["ts"])
        if len(pts) < 5 or pts[0][0] - max(old["ts"], called) > 12 * HOUR or _unseen_port(pts): continue
        met = db.read("SELECT mmsi,mmsi2 FROM alerts WHERE type='sts' AND (mmsi=? OR mmsi2=?) AND ts BETWEEN ? AND ?", (m, m, at["arrived"] - HOUR, (at["left"] or now) + HOUR))
        tonnes = tidy(abs(ships.afloat(h, r["value"]) - ships.afloat(h, old["value"])))
        out.append({"mmsi": m, "severity": 3 if met else 2, "at": (at["lat"], at["lon"]), "key": r["ts"], "title": f"Draught {'rose' if diff > 0 else 'fell'} from {old['value']:g} to {r['value']:g} m with no port call",
                    "details": {"draught_before": old["value"], "draught_after": r["value"], "changed": r["ts"], "stopped_h": round(((at["left"] or at["seen"]) - at["arrived"]) / HOUR), "about_tonnes": tonnes,
                                "note": f"It stopped at sea in between. About {tonnes:,} t {'taken on' if diff > 0 else 'put off'} would explain it, as would ballast water or a corrected typing error."}})
    return out


def findings(now) -> list[dict]:
    """Alerts due, less those already raised for the same event."""
    return [f | {"kind": k} for k, fn in (("draught", moved), ("deviation", turned)) for f in fn(now) if not db.read("SELECT 1 FROM alerts WHERE type=? AND mmsi=? AND ts>=? LIMIT 1", (k, f["mmsi"], f["key"]))]


async def run():
    """Keeps the history: typed values every 5 minutes, port calls and checks every 30."""
    await asyncio.to_thread(tracker.load)
    await asyncio.sleep(45)
    n = 0
    while True:
        try:
            await asyncio.to_thread(poll, list(fleet.v.values()))
            if n % 6 == 0:
                now = int(time.time())
                closed = await asyncio.to_thread(tracker.run)
                await asyncio.to_thread(tracker.save, now)
                for f in await asyncio.to_thread(findings, now):
                    if v := fleet.v.get(f["mmsi"]): fleet.engine.raise_alert(f["kind"], v, f["severity"], f["title"], f["details"], cooldown=5 * 86400, key=f["key"], at=f["at"])
                if n % 288 == 0: await asyncio.to_thread(purge, now)
                log.info("%d stops closed, %d ships stopped now", closed, len(tracker.open))
        except Exception: log.exception("voyage update failed")
        n += 1
        await asyncio.sleep(300)


# ------------------------------------------------------------------ who is coming to a port, and will weather hold them up
REACH = 4000            # NM worked out along the water; farther ships get a straight-line distance
POINTS = 10             # weather is asked for at the port and at most this many places on the way
# Judgement, not a standard: many ports stop pilot boats near 3 to 4 m waves and container cranes near 40 kn, and big ships slow down from about 4 m.
PORT_SHUT, PORT_SLOW, SEA_ROUGH, SEA_SEVERE = (3.5, 40), (2.5, 30), (4, 34), (6, 48)       # (waves m, wind kn)
_arrivals: dict[str, tuple] = {}
_arr_lock = threading.Lock()


def _over(x, lim): return x is not None and ((x["wave_m"] or 0) >= lim[0] or (x["wind_kn"] or 0) >= lim[1])


def _hour(series, t, hold):
    """The forecast nearest to t, or the weather now when asking what happens if it stays like this. None beyond the forecast."""
    if not series: return None
    x = min(series, key=lambda s: abs(s["ts"] - (time.time() if hold else t)))
    return x if hold or abs(x["ts"] - t) < 2 * HOUR else None


def _delay(steps, port, eta, hold, whole) -> dict:
    """{risk, delay_h: [low, high], why} for one ship. steps = [(ts, series)] along its way, 6 hours apart; whole: they cover most of it."""
    seas = [_hour(s, t, hold) for t, s in steps]
    rough, severe = sum(_over(x, SEA_ROUGH) for x in seas) * 6, sum(_over(x, SEA_SEVERE) for x in seas) * 6
    window = [_hour(port, eta + k * HOUR, hold) for k in range(-3, 25, 3)]
    if not any(window) or not whole and not any(_over(x, PORT_SLOW) for x in window): return {"risk": "unknown", "delay_h": None, "why": "No weather could be fetched" if not port else "Arrives after the forecast ends" if not any(window) else "The weather on its way could not be checked"}
    shut = next((k for k, x in enumerate(window) if not _over(x, PORT_SHUT)), len(window)) * 3
    low, high = rough * .1 + severe * .15 + shut, rough * .3 + severe * .35 + shut * 1.5       # slowing by 10 to 30% in rough seas, 25 to 65% in severe ones
    why = [f"about {rough} h of its way in rough seas"] if rough else []
    if shut: why.append("waves or wind off the port that usually stop pilots or cranes")
    elif any(_over(x, PORT_SLOW) for x in window[:4]): why.append("fresh conditions off the port on arrival"); high = max(high, 4)
    risk = "high" if shut >= 6 or high >= 12 else "medium" if high >= 4 else "low"
    return {"risk": risk, "delay_h": [round(low), round(high)] if high >= 1 else [0, 0], "why": first_up("; ".join(why)) if why else "No rough weather on its way or off the port"}


def port_named(text):
    """A port from a name or code typed by a user. (Port, confidence) or None."""
    d = ports.parse(text, None, None)
    return d["port"] if d["port"] and d["confidence"] != "low" else None


def arrivals(port: str) -> dict:
    """{"port": {name, code, lat, lon} | None, "items": [{mmsi, name, type, distance_nm, basis: sea|straight, eta_reported, eta_estimated, risk, delay_h, why, holds}], "waiting": ships already there, "due": ships that should have arrived since last heard, "weather", "note"}

    `holds` is the same judgement if the weather stays exactly as it is now, instead of following the forecast."""
    p, now = port_named(port), int(time.time())
    if not p: return {"port": None, "items": [], "waiting": 0, "note": "No port of that name is known"}
    with _arr_lock:             # one at a time: each builds a distance map of the sea around the port
        if (c := _arrivals.get(p.name)) and now - c[0] < 600: return c[1]
        out = _arriving(p, now)
        if len(_arrivals) > 30: _arrivals.clear()
        _arrivals[p.name] = (now, out)
        return out


def _arriving(p, now):
    ships_, waiting = [], 0
    for v in list(fleet.v.values()):
        if v.type not in (1, 2) or not v.dest or v.lat is None or now - v.ts > 86400 or ships.inland(v.type, v.imo, v.length, v.beam, v.draught, flag_of(v.mmsi)): continue
        d = ports.parse(v.dest, v.lat, v.lon)
        if d["kind"] != "port" or d["confidence"] == "low" or nm(d["port"].lat, d["port"].lon, p.lat, p.lon) > 15: continue
        if nm(v.lat, v.lon, p.lat, p.lon) < 25 and (v.sog or 0) < 3: waiting += 1
        else: ships_.append(v)
    sea = searoute.reach(p.lat, p.lon, REACH) if ships_ else None
    rows, places, approaches, due = [], Counter(), Counter(), 0
    where: dict[tuple, tuple] = {}
    for v in ships_:
        far = sea and sea[0](v.lat, v.lon)
        moving = (v.sog or 0) >= 5
        speed = v.sog if moving else TYPICAL["tanker" if v.type == 2 else "bulk"]
        dist = far or nm(v.lat, v.lon, p.lat, p.lon)
        eta, steps = int(v.ts + dist / speed * HOUR), []
        if eta < now - 3 * HOUR: due += 1; continue         # should have arrived since we last heard it
        path = sea[1](v.lat, v.lon) if far else []
        if path:
            if len(path) > 4: approaches[path[-4]] += 1
            for t in range(max(now, v.ts), min(eta, now + 7 * 86400), 6 * HOUR):
                la, lo = path[min(len(path) - 1, int((t - v.ts) / max(1, eta - v.ts) * len(path)))]
                cell = (round(la / 2.5), round(lo / 2.5))
                where.setdefault(cell, (la, lo)); places[cell] += 1; steps.append((t, cell))
        rows.append((v, dist, bool(far), eta, steps, moving))
    off = approaches.most_common(1)[0][0] if approaches else (p.lat, p.lon)         # where pilots board: the harbour itself often has no wave forecast
    at_port = weather.series(*off, 0, 7) if rows else []
    sky = {c: weather.series(*where[c], 0, 7) for c, _ in places.most_common(POINTS)} if at_port else {}
    items = []
    for v, dist, far, eta, steps, moving in sorted(rows, key=lambda r: r[3])[:200]:
        known = [(t, sky[c]) for t, c in steps if sky.get(c)]
        whole = far and len(known) >= .6 * len(steps)
        x = _delay(known, at_port, eta, False, whole)
        items.append({"mmsi": v.mmsi, "name": v.name, "type": v.type, "length": v.length, "lat": v.lat, "lon": v.lon, "sog": v.sog, "distance_nm": round(dist), "basis": "sea" if far else "straight", "eta_reported": eta_time(v.eta, now), "eta_estimated": eta,
                      "stopped": not moving, **x, "checked": f"{len(known)} of {len(steps)}", "holds": {k: q for k, q in _delay(known, at_port, eta, True, whole).items() if k != "why"}})
    ahead = [x for x in at_port if now <= x["ts"] < now + 5 * 86400]
    top = lambda k: max((x[k] for x in ahead if x[k] is not None), default=None)
    return {"port": {"name": p.name, "code": p.code, "lat": p.lat, "lon": p.lon}, "items": items, "total": len(rows), "waiting": waiting, "due": due, "weather": {"max_wind_kn": top("wind_kn"), "max_wave_m": top("wave_m"), "days": 5} if ahead else None,
            "note": "Ships heard in the last day that broadcast this destination. Times assume present speed; delays are rough judgements from the forecast off the port and at up to ten places on the way. Ships far from shore receivers are missing."
                    + ("" if at_port or not rows else " The weather service gave no answer, so delays were not judged.")}
