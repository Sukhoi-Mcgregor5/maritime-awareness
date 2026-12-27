"""Behaviour detection. Per-message checks run inline; pair and silence checks run in a one-minute sweep.

Alerts are leads, not findings: terrestrial AIS has holes, so silence is only flagged where other
ships were still being heard at the place the vessel should have been.
"""

import asyncio
import json
import logging
import time
from collections import defaultdict

from config import settings
from database import db
from ontology.geo import dead_reckon, in_box, in_polygon, nearest_cable, nm, on_cable, shore_nm
from ingestion import openwaters
from ontology.models import AREAS, SOURCE_BOXES, TYPES, Vessel, valid_imo

log = logging.getLogger("detect")
WINDOW = 1800


def cell(lat, lon):
    return int(lat + 90) * 360 + int(lon + 180) % 360


class Engine:
    def __init__(self, fleet):
        self.f = fleet
        self.zones: list[dict] = []
        self.recent: dict[tuple, int] = {}         # (type, mmsi, other) -> ts, for de-duplication
        self.gaps: dict[int, int] = {}             # mmsi -> open gap alert id
        self.pairs: dict[tuple, list] = {}         # (mmsi, mmsi) -> [first, last]
        self.heard, self.heard_prev, self.window = defaultdict(set), {}, 0
        self.jumps: dict[int, dict[int, int]] = defaultdict(dict)   # cell -> {mmsi: ts}, GNSS interference picture
        self.queue: asyncio.Queue = asyncio.Queue()

    def load(self):
        now = int(time.time())
        for a in db.read("SELECT id,ts,type,mmsi,mmsi2,ended FROM alerts WHERE ts>?", (now - 30 * 86400,)):
            self.recent[(a["type"], a["mmsi"], a["mmsi2"])] = a["ts"]
            if a["type"] == "dark" and not a["ended"]: self.gaps[a["mmsi"]] = a["id"]
        self.load_zones()

    def load_zones(self):
        zs = []
        for z in db.read("SELECT * FROM zones"):
            z["ring"] = json.loads(z["ring"])
            xs, ys = [p[0] for p in z["ring"]], [p[1] for p in z["ring"]]
            z["box"] = (min(ys), min(xs), max(ys), max(xs))
            z["typeset"] = {TYPES.index(t) for t in (z["types"] or "").split(",") if t in TYPES}
            zs.append(z)
        self.zones = zs
        for v in self.f.v.values(): v.zones = None   # unknown: first fix sets it without alerting

    # ------------------------------------------------------------------ raising
    def raise_alert(self, kind, v, severity, title, details=None, other: Vessel | None = None, cooldown=12 * 3600, key=None):
        now = int(time.time())
        k = (kind, v.mmsi, other.mmsi if other else key)
        if now - self.recent.get(k, 0) < cooldown: return
        self.recent[k] = now
        for x in (v, other):
            if x is not None:
                x.events = (x.events or {}) | {kind: now}
                self.f.rescore(x)
        if max(v.risk, other.risk if other else 0) >= 50: severity += 1
        self.queue.put_nowait((now, kind, min(4, severity), v.mmsi, other.mmsi if other else None, v.name or str(v.mmsi),
                               v.lat, v.lon, title, dict(details or {}, type=TYPES[v.type], risk=v.risk, sog=v.sog)))

    def raise_event(self, kind, severity, title, lat, lon, details=None, name="Unidentified ship"):
        """An alert about something with no MMSI. The caller de-duplicates. Event loop only, like raise_alert."""
        self.queue.put_nowait((int(time.time()), kind, min(4, severity), None, None, name, lat, lon, title, details or {}))

    async def writer(self):
        while True:
            a = await self.queue.get()
            try:
                if a[1] == "dark" and await self.heard_elsewhere(a[3], a[9]["last_seen"]):
                    self._forget(a[3], "dark")
                    continue
                if a[1] == "cable":
                    name, dist = await asyncio.to_thread(nearest_cable, a[6], a[7])
                    if dist > 4:
                        self._forget(a[3], "cable")
                        continue
                    a[9].update(cable=name, distance_nm=round(dist, 1), note="Public cable routes are indicative, not surveyed positions")
                i = await db.awrite("INSERT INTO alerts(ts,type,severity,mmsi,mmsi2,name,lat,lon,title,details,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                    (*a[:9], json.dumps(a[9]), a[0]))
                if a[1] == "dark": self.gaps[a[3]] = i
            except Exception:
                log.exception("alert not stored")

    def _forget(self, mmsi, kind):
        v = self.f.v.get(mmsi)
        if v and v.events: v.events.pop(kind, None); self.f.rescore(v)

    async def heard_elsewhere(self, mmsi, since):
        """Latest state if any receiver in the global network heard the ship after `since`."""
        if not settings.live_feeds: return None
        try: r = await asyncio.to_thread(openwaters.lookup, mmsi)
        except Exception as e:
            log.info("gap check failed for %s: %s", mmsi, e)
            return None
        return r if r and r["ts"] > since + 600 else None

    async def recheck_gaps(self):
        """Ships that went silent here may reappear outside the analysed areas."""
        for m, i in list(self.gaps.items())[-25:]:
            v = self.f.v.get(m)
            if v and (r := await self.heard_elsewhere(m, v.ts)) and m in self.gaps: self._gap_closed(v, v.ts, r["ts"], (r["lat"], r["lon"]))
            await asyncio.sleep(3)

    # ------------------------------------------------------------------ per message
    def accept(self, v, r, now):
        """False rejects a fix that is physically impossible until a second one confirms it."""
        if v.lat is None or not v.ts: return True
        d = nm(v.lat, v.lon, r["lat"], r["lon"])
        hours = max(now - v.ts, 20) / 3600
        if d < 10 or d / hours < 70:
            v.jump = None
            return True
        j = v.jump
        if j and now - j[0] < 1800 and nm(j[1], j[2], r["lat"], r["lon"]) / (max(now - j[0], 20) / 3600) < 70:
            v.jump = None            # consistent at the new place: a real displacement
            self.jumps[cell(v.lat, v.lon)][v.mmsi] = now
            if v.klass == "A" and v.n > 5:
                self.raise_alert("jump", v, 2, f"Moved {d:.0f} NM in {hours * 60:.0f} min ({d / hours:.0f} kn implied)",
                                 {"from": [v.lat, v.lon], "to": [r["lat"], r["lon"]], "implied_kn": round(d / hours),
                                  "note": "GNSS interference, spoofing, or two transmitters sharing one MMSI"}, cooldown=3 * 86400)
            v.a_ts = 0
            return True
        v.jump = (now, r["lat"], r["lon"])
        return False

    def on_static(self, v, old_imo, old_name, now):
        if old_imo and v.imo and old_imo != v.imo:
            self._identity(v, now, "imo", old_imo, v.imo)
            if valid_imo(old_imo) and valid_imo(v.imo):
                self.raise_alert("identity", v, 3, f"IMO number changed from {old_imo} to {v.imo}", {"old": old_imo, "new": v.imo})
        if old_name and v.name and old_name != v.name:
            self._identity(v, now, "name", old_name, v.name)
        if v.imo and valid_imo(v.imo):
            m = self.f.by_imo.get(v.imo)
            o = self.f.v.get(m) if m and m != v.mmsi else None
            if o and now - max(o.ts, o.static_ts) < 3600:
                self.raise_alert("identity", v, 3, f"IMO {v.imo} also broadcast by MMSI {o.mmsi}", {"imo": v.imo, "other_name": o.name}, other=o, cooldown=7 * 86400)

    def _identity(self, v, now, field, old, new):
        asyncio.get_running_loop().create_task(db.awrite("INSERT INTO identity(mmsi,ts,field,old,new) VALUES(?,?,?,?,?)", (v.mmsi, now, field, str(old), str(new))))

    def on_position(self, v, prev_ts, now):
        if v.mmsi >= 900_000_000:
            if v.nav == 14:
                kind = {970: "AIS-SART", 972: "Man-overboard beacon", 974: "EPIRB"}[v.mmsi // 1_000_000]
                self.raise_alert("distress", v, 4, f"{kind} transmitting", {"note": "Often a test or accidental activation. Rescue services are the authority."})
            return
        w = now // WINDOW
        if w > self.window: self.heard_prev, self.heard, self.window = (self.heard if w == self.window + 1 else {}), defaultdict(set), w
        if w >= self.window - 1: (self.heard if w == self.window else self.heard_prev).setdefault(cell(v.lat, v.lon), set()).add(v.mmsi)

        if v.mmsi in self.gaps: self._gap_closed(v, prev_ts, now)
        if self.zones: self._zones(v, now)
        if v.listing and (m := self.f.match(v)) and m["match"] == "imo" and "sanction" in m["risk"].split(";"):
            area = next((k for k, b in AREAS.items() if in_box(v.lat, v.lon, b)), None)
            if area: self.raise_alert("listed", v, 1, f"In {area}. IMO {v.imo} matches {m['name']}", {"destination": v.dest, "datasets": m["datasets"]}, cooldown=14 * 86400)
        if v.mmsi in self.f.watch and prev_ts and now - prev_ts > 6 * 3600:
            self.raise_alert("watch", v, 1, f"Back on AIS after {(now - prev_ts) / 3600:.0f} h", {"label": self.f.watch[v.mmsi]})

        # stationary / drifting anchor point
        if not v.a_ts or nm(v.a_lat, v.a_lon, v.lat, v.lon) > settings.loiter_radius_nm:
            v.a_lat, v.a_lon, v.a_ts = v.lat, v.lon, now
        held = v.nav in (1, 5, 6)
        big = v.type in (1, 2)
        if big and not held and now - v.a_ts > settings.loiter_hours * 3600 and shore_nm(v.lat, v.lon) >= 12:
            self.raise_alert("loiter", v, 1, f"Within {settings.loiter_radius_nm} NM for {(now - v.a_ts) / 3600:.1f} h, not reported at anchor",
                             {"since": v.a_ts, "shore_nm": shore_nm(v.lat, v.lon)}, cooldown=2 * 86400)

        # slow over a cable corridor, offshore
        if v.klass == "A" and v.type in (0, 1, 2, 10) and v.sog is not None and v.sog < 4 and on_cable(v.lat, v.lon) and shore_nm(v.lat, v.lon) >= 12:
            if not v.slow_ts: v.slow_ts = now
            elif now - v.slow_ts > settings.cable_minutes * 60:
                self.raise_alert("cable", v, 2, f"Under 4 kn over a cable corridor for {(now - v.slow_ts) // 60} min", {"since": v.slow_ts, "nav": v.nav}, cooldown=3 * 86400)
        else: v.slow_ts = 0

    def _zones(self, v, now):
        inside = {z["id"] for z in self.zones if z["box"][0] <= v.lat <= z["box"][2] and z["box"][1] <= v.lon <= z["box"][3] and in_polygon(v.lat, v.lon, z["ring"])}
        was, v.zones = v.zones, inside
        if was is None or was == inside: return
        for z in self.zones:
            a, b = z["id"] in was, z["id"] in inside
            if a == b or (z["typeset"] and v.type not in z["typeset"]) or (z["listed_only"] and v.risk < 50): continue
            if (b and z["on_enter"]) or (a and z["on_exit"]):
                self.raise_alert("zone", v, z["severity"], f"{'Entered' if b else 'Left'} {z['name']}", {"zone": z["name"]}, cooldown=3600, key=z["id"] * 2 + b)

    def _gap_closed(self, v, prev_ts, now, at=None):
        i = self.gaps.pop(v.mmsi)
        lat, lon = at or (v.lat, v.lon)

        def close():
            r = db.read("SELECT lat,lon,details FROM alerts WHERE id=?", (i,))
            if r:
                d = json.loads(r[0]["details"]) | {"gap_hours": round((now - prev_ts) / 3600, 1), "reappeared": [lat, lon], "moved_nm": round(nm(r[0]["lat"], r[0]["lon"], lat, lon), 1)}
                db.write("UPDATE alerts SET ended=?,details=?,updated=? WHERE id=?", (now, json.dumps(d), now, i))
        asyncio.get_running_loop().create_task(asyncio.to_thread(close))

    # ------------------------------------------------------------------ sweeps
    def covered(self, lat, lon, n=3):
        c = cell(lat, lon)
        return len(self.heard.get(c, ())) >= n or len(self.heard_prev.get(c, ())) >= n

    def sweep_gaps(self, now):
        for v in self.f.v.values():
            silent = now - v.ts
            if silent < settings.gap_minutes * 60 or silent > 12 * 3600 or v.mmsi in self.gaps: continue
            if v.klass != "A" or v.type not in (1, 2, 4) or v.n < 8 or (v.sog or 0) < 4 or v.cog is None: continue
            s = self.f.sources.get(v.src)
            if not s or not s["up"] or now - s["last"] > 1500 or v.ts < s["since"] + 1800 or silent < 9 * v.interval: continue     # our own outage, or a vessel rarely heard anyway
            if shore_nm(v.lat, v.lon) < 10: continue                                      # likely entering port
            legs = [dead_reckon(v.lat, v.lon, v.cog, v.sog * h) for h in (0, .5, 1, silent / 3600)]
            boxes = SOURCE_BOXES.get(v.src)       # sailing out of an analysed area is not a gap
            if boxes and not any(all(in_box(*p, b) for p in legs) for b in boxes): continue
            if not all(self.covered(*p) for p in legs): continue
            if shore_nm(*legs[-1]) < 5: continue
            self.raise_alert("dark", v, 2, f"Silent {silent // 60} min while under way at {v.sog:.0f} kn in an area with working coverage",
                             {"last_seen": v.ts, "expected": [round(x, 3) for x in legs[-1]], "reports_before": v.n, "shore_nm": shore_nm(v.lat, v.lon)}, cooldown=24 * 3600)

    def sweep_pairs(self, now):
        grid = defaultdict(list)
        for v in self.f.v.values():
            if v.type in (1, 2) and v.lat is not None and now - v.ts < 1800 and (v.sog or 0) < 3 and v.length >= 60 and v.nav != 5 and shore_nm(v.lat, v.lon) >= 6:
                grid[(int(v.lat * 100), int(v.lon * 100))].append(v)
        seen = set()
        for (a, b), vs in grid.items():
            near = [w for i in (-1, 0, 1) for j in (-1, 0, 1) for w in grid.get((a + i, b + j), ())]
            for v in vs:
                for w in near:
                    if v.mmsi >= w.mmsi or 2 not in (v.type, w.type) or nm(v.lat, v.lon, w.lat, w.lon) > settings.sts_distance_nm: continue
                    k = (v.mmsi, w.mmsi)
                    seen.add(k)
                    p = self.pairs.setdefault(k, [now, now]); p[1] = now
                    if now - p[0] >= settings.sts_minutes * 60:
                        self.raise_alert("sts", v, 2, f"Alongside {w.name or w.mmsi} for {(now - p[0]) // 60} min, {shore_nm(v.lat, v.lon)} NM offshore",
                                         {"since": p[0], "with": w.name, "with_type": TYPES[w.type], "with_risk": w.risk, "shore_nm": shore_nm(v.lat, v.lon)}, other=w, cooldown=3 * 86400)
        for k in [k for k, p in self.pairs.items() if k not in seen and now - p[1] > 1800]: del self.pairs[k]

    def interference(self):
        """1-degree cells where several ships' positions jumped in the last 6 hours."""
        now, out = time.time(), []
        for c, m in list(self.jumps.items()):
            for k in [k for k, t in m.items() if now - t > 6 * 3600]: del m[k]
            if not m: del self.jumps[c]
            elif len(m) >= 3: out.append({"lat": c // 360 - 90, "lon": c % 360 - 180, "n": len(m)})
        return out

    async def run(self):
        while True:
            await asyncio.sleep(60)
            try:
                now = int(time.time())
                self.sweep_gaps(now)
                await asyncio.sleep(0)
                self.sweep_pairs(now)
                self.recent = {k: t for k, t in self.recent.items() if now - t < 30 * 86400}
            except Exception:
                log.exception("sweep failed")
