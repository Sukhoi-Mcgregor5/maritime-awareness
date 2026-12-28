"""Behaviour detection. Per-message checks run inline; pair and silence checks run in sweeps every few minutes.

Alerts are leads, not findings, and a lead has to survive the ordinary explanations first: silence is judged against how
well ships are heard at that place and hour, a stop against where ships usually stop, slowness over a cable against what
the ship did there. What cannot be settled when it happens is graded or withdrawn when the ship is heard again."""

import asyncio
import json
import logging
import time
from collections import defaultdict

from config import settings
from database import db
from fleet import unpack
from detection.baseline import KEEP, SLOT, Baseline, rcell
from ontology.entities import FIRM
from ontology.geo import cables_near, dead_reckon, in_box, in_polygon, nearest_port, nm, on_cable, ports, reversals, shore_nm, thin
from ingestion import openwaters
from ontology.models import AREAS, SOURCE_BOXES, TYPES, Vessel, flag_of, valid_imo

log = logging.getLogger("detect")
db.ensure("CREATE TABLE IF NOT EXISTS baseline(id INTEGER PRIMARY KEY CHECK(id=1), ts INTEGER, data BLOB)")

UNLIKELY = 7.0          # surprise (natural log) needed before silence is an alert: missed by chance less than once in 1,000
EDGE = .03              # where more than 3 % of reports are a ship's last, ships routinely sail out of reception
WAITING = 4             # this many stops nearby make a place a known waiting area
HABIT = 3               # this many other ships lost at the same spot within two days make it a hole in reception
JAM_NM, JAM_SHIPS = 60, 3
STALE = {1: 3, 2: 7, 3: 30, 4: 30}      # days an unattended alert stays open, by severity
def span(s) -> str: return f"{s // 60:.0f} min" if s < 7200 else f"{s / 3600:.0f} h"


RULES = 2               # raise to look again at open alerts after changing the rules
STATED = (1, 5, 6)      # at anchor, moored, aground: the ship says it is stopped


class Engine:
    def __init__(self, fleet):
        self.f = fleet
        self.zones: list[dict] = []
        self.recent: dict[tuple, int] = {}         # (type, mmsi, other) -> ts, for de-duplication
        self.gaps: dict[int, dict] = {}            # mmsi -> open gap {id, ts, lat, lon, sog, cog, draught}
        self.back: dict[int, tuple] = {}           # mmsi -> (ts, draught before) after an unexplained gap, waiting for a new draught
        self.pairs: dict[tuple, list] = {}         # (mmsi, mmsi) -> [first, last, nearest, farthest]
        self.held: list[tuple] = []                # (ts, mmsi, lat, lon) of gaps that ended with time unaccounted for
        self.spots: list[tuple] = []               # (ts, mmsi, lat, lon) where ships fell silent in the last two days
        self.base = Baseline()
        self.jams: list[dict] = []                 # active interference: {id, lat, lon, to, ts, ships}
        self.jumps: list[tuple] = []               # (ts, mmsi, from, to, alert key) of the last day
        self.imo: dict[int, tuple] = {}            # mmsi -> (old, new, since): changes waiting to prove lasting
        self.queue: asyncio.Queue = asyncio.Queue()
        self.tasks: set = set()
        self.done = defaultdict(int)               # job -> last run, for tick()
        self.day = 0

    def load(self):
        now = int(time.time())
        for a in db.read("SELECT id,ts,type,mmsi,mmsi2,lat,lon,ended,details FROM alerts WHERE ts>? ORDER BY ts", (now - 30 * 86400,)):
            self.recent[(a["type"], a["mmsi"], a["mmsi2"])] = a["ts"]
            if a["type"] == "dark" and not a["ended"] and now - a["ts"] < 7 * 86400:
                d = json.loads(a["details"] or "{}")
                self.gaps[a["mmsi"]] = {"id": a["id"], "told": True, "ts": d.get("last_seen", a["ts"]), "lat": a["lat"], "lon": a["lon"], "sog": d.get("sog") or 0, "cog": d.get("cog"), "draught": d.get("draught") or 0}
            if a["type"] == "jump" and a["mmsi"] is None and not a["ended"]:
                d = json.loads(a["details"] or "{}")
                self.jams.append({"id": a["id"], "lat": a["lat"], "lon": a["lon"], "to": d.get("to"), "ts": d.get("last_jump", a["ts"]), "ships": {int(m) for m in d.get("ships", "").split(", ") if m}, "n": d.get("jumps", 0)})
        if r := db.read("SELECT data FROM baseline"):
            try: self.base.restore(r[0]["data"])
            except Exception: log.exception("reception history unreadable, learning again")
        self.spots = [tuple(x) for x in db.get("lost_spots", [])]
        self.load_zones()

    def load_zones(self, rows=None):
        zs = []
        for z in db.read("SELECT * FROM zones") if rows is None else rows:
            z["ring"] = json.loads(z["ring"])
            xs, ys = [p[0] for p in z["ring"]], [p[1] for p in z["ring"]]
            z["box"] = (min(ys), min(xs), max(ys), max(xs))
            z["typeset"] = {TYPES.index(t) for t in (z["types"] or "").split(",") if t in TYPES}
            zs.append(z)
        self.zones = zs
        for v in self.f.v.values(): v.zones = None   # unknown: first fix sets it without alerting

    # ------------------------------------------------------------------ raising
    def raise_alert(self, kind, v, severity, title, details=None, other: Vessel | None = None, cooldown=12 * 3600, key=None, at=None):
        """Queue an alert unless the same one was raised within the cooldown. `at` places it elsewhere than the ship is now."""
        now, (lat, lon) = int(time.time()), at or (v.lat, v.lon)
        k = (kind, v.mmsi, other.mmsi if other else key)
        if now - self.recent.get(k, 0) < cooldown: return
        self.recent[k] = now
        if max(v.risk, other.risk if other else 0) >= 50: severity += 1
        severity = min(4, severity)
        for x in (v, other):
            if x is not None: self._mark(x, kind, now, severity)
        self.queue.put_nowait((now, kind, severity, v.mmsi, other.mmsi if other else None, v.name or str(v.mmsi),
                               lat, lon, title, dict(details or {}, type=TYPES[v.type], risk=v.risk, sog=v.sog)))
        return True

    def raise_event(self, kind, severity, title, lat, lon, details=None, name="Unidentified ship"):
        """An alert about something with no MMSI. The caller de-duplicates. Event loop only, like raise_alert."""
        self.queue.put_nowait((int(time.time()), kind, min(4, severity), None, None, name, lat, lon, title, details or {}))

    def _mark(self, v, kind, now, severity):
        v.events = (v.events or {}) | {kind: now}
        v.grade = (v.grade or {}) | {kind: severity}
        self.f.rescore(v)

    def _forget(self, mmsi, kind):
        v = self.f.v.get(mmsi)
        if v and v.events: v.events.pop(kind, None); (v.grade or {}).pop(kind, None); self.f.rescore(v)

    def _later(self, fn, *a):
        """Database work off the loop. The task is kept: an unreferenced one can be garbage collected half way."""
        async def go():
            try: await asyncio.to_thread(fn, *a)
            except Exception: log.exception("%s failed", fn.__name__)
        t = asyncio.get_running_loop().create_task(go())
        self.tasks.add(t); t.add_done_callback(self.tasks.discard)

    async def writer(self):
        while True:
            a = await self.queue.get()
            try: await self.store(a)
            except Exception: log.exception("alert not stored")

    async def flush(self):
        """Write what is still waiting (shutdown and replay)."""
        while not self.queue.empty(): await self.store(self.queue.get_nowait())
        if self.tasks: await asyncio.gather(*self.tasks)

    async def store(self, a):
        a = list(a)
        kind, m, d, gap = a[1], a[3], a[9], None
        if kind == "dark" and "gap_hours" not in d:
            gap = self.gaps.get(m)
            if not gap or gap["id"] or await self.heard_elsewhere(m, d["last_seen"]) or self.gaps.get(m) is not gap:      # back already, or heard by another receiver
                if gap and not gap["id"]: self.gaps.pop(m, None)
                return self._forget(m, "dark")
        if kind == "cable" and m is not None and not await asyncio.to_thread(self.cable_facts, a):
            return self._forget(m, "cable")
        ended = d.pop("ended", None)
        i = await db.awrite("INSERT INTO alerts(ts,type,severity,mmsi,mmsi2,name,lat,lon,title,details,updated,ended) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (*a[:9], json.dumps(d), a[0], ended))
        if gap: gap["id"] = i
        if kind == "jump" and m is None:
            for j in self.jams:
                if j["id"] is None: j["id"] = i; await asyncio.to_thread(self._absorb, list(j["ships"]), a[0])       # alerts on single ships were queued before this one

    def close(self, i, note, disposition=None, severity=None, ended=None, extra=None):
        """Settle an alert nobody has touched, saying why. Severity only goes up. Runs in a thread."""
        r = db.read("SELECT status,severity,details,ended,disposition,assignee FROM alerts WHERE id=?", (i,))
        if not r: return
        r, now = r[0], int(time.time())
        d, mine = json.loads(r["details"] or "{}") | (extra or {}), r["status"] == "open" and not r["assignee"] and not r["disposition"]
        if note: d["outcome"] = note
        shut = mine and disposition is not None
        if shut: d["closed_by"] = "system"
        db.write("UPDATE alerts SET status=?,disposition=?,severity=max(severity,?),ended=coalesce(ended,?),details=?,updated=? WHERE id=?",
                 ("closed" if shut else r["status"], (disposition or None) if shut else r["disposition"], severity or 0, ended, json.dumps(d), now, i))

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
        for m, g in list(self.gaps.items())[-25:]:
            if g["id"] and (r := await self.heard_elsewhere(m, g["ts"])) and self.gaps.get(m) is g:
                self._gap_closed(self.f.v.get(m) or Vessel(m), r["ts"], r["lat"], r["lon"], r["sog"], r["draught"], r["nav"])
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
            if v.klass == "A" and v.n > 5: self._jumped(v, r, now, d, hours)
            v.a_ts = v.stop = 0
            return True
        v.jump = (now, r["lat"], r["lon"])
        return False

    def _jumped(self, v, r, now, d, hours):
        """One ship jumping may be a shared MMSI. Several in one place is interference with satellite navigation: one alert for all."""
        a, b = (v.lat, v.lon), (r["lat"], r["lon"])
        self.jumps = [j for j in self.jumps if now - j[0] < 86400] + [(now, v.mmsi, a, b)]
        for j in self.jams:
            spots = [(j["lat"], j["lon"])] + [j["to"]] * bool(j["to"])
            if any(nm(*p, *q) < 2 * JAM_NM for p in (a, b) for q in spots) or any(x[1] in j["ships"] and nm(*p, *q) < JAM_NM for x in self.jumps[:-1] for p in (a, b) for q in x[2:4]):
                j["ships"].add(v.mmsi); j["ts"], j["n"] = now, j["n"] + 1
                return self._centre(j)
        same = [j for j in self.jumps if any(nm(*p, *q) < JAM_NM for p in (a, b) for q in j[2:4])]
        ships = {j[1] for j in same}
        if len(ships) >= JAM_SHIPS:
            j = {"id": None, "lat": a[0], "lon": a[1], "to": None, "ts": now, "ships": ships, "n": len(same)}
            self._centre(j); self.jams.append(j)
            title, facts = self._jam_text(j)
            self.raise_event("jump", 2, title, j["lat"], j["lon"], facts, "Regional interference")
            for m in ships: self._forget(m, "jump")
            return
        self.raise_alert("jump", v, 1, f"Moved {d:.0f} NM in {hours * 60:.0f} min ({d / hours:.0f} kn implied)",
                         {"from": list(a), "to": list(b), "implied_kn": round(d / hours),
                          "note": "Most likely two transmitters sharing one MMSI" if d > 1000 else "GNSS interference, spoofing, or two transmitters sharing one MMSI"}, cooldown=3 * 86400)

    def _centre(self, j):
        """Middle of the true positions. False ones often collapse onto one point far away, which is kept as `to`."""
        ends = [p for x in self.jumps if x[1] in j["ships"] for p in x[2:4]]
        tight = max(ends, key=lambda p: sum(nm(*p, *q) < 3 for q in ends) * (3 if shore_nm(*p) == 0 else 1))       # usually an airport, so on land
        fake = tight if sum(nm(*tight, *q) < 3 for q in ends) >= max(3, len(ends) / 4) else None
        real = [p for p in ends if not fake or nm(*p, *fake) > JAM_NM] or ends
        j["lat"], j["lon"] = (round(sorted(p[i] for p in real)[len(real) // 2], 3) for i in (0, 1))
        j["to"] = [round(x, 3) for x in fake] if fake and nm(*fake, j["lat"], j["lon"]) > JAM_NM else None

    def _jam_text(self, j):
        n = len(j["ships"])
        return (f"Satellite navigation interference near {nearest_port(j['lat'], j['lon'])[0]}: positions of {n} ships jumped",
                {"ships": ", ".join(map(str, sorted(j["ships"])[:200])), "ships_affected": n, "jumps": j["n"], "to": j["to"], "last_jump": j["ts"],
                 "note": "Reported positions in this area are unreliable while this lasts. The ships are affected by it, not the cause."})

    def _absorb(self, ships, now):
        for m in ships:
            for r in db.read("SELECT id FROM alerts WHERE mmsi=? AND type='jump' AND status='open' AND ts>?", (m, now - 86400)):
                self.close(r["id"], "Part of interference affecting several ships in the area, covered by one regional alert", "explained", ended=now)

    def on_static(self, v, old_imo, old_name, now):
        if old_imo and v.imo and old_imo != v.imo:
            self._identity(v, now, "imo", old_imo, v.imo)
            p = self.imo.get(v.mmsi)
            if p and v.imo == p[0]: self.imo[v.mmsi] = (*p[:2], 0)                                 # flips back: two transmitters or a set being programmed
            elif valid_imo(old_imo) and valid_imo(v.imo) and not (p and not p[2]): self.imo[v.mmsi] = (old_imo, v.imo, now)
        if (p := self.imo.get(v.mmsi)) and p[2] and v.imo == p[1] and now - p[2] > settings.identity_hours * 3600:
            del self.imo[v.mmsi]
            slip = sum(x != y for x, y in zip(str(p[0]), str(p[1]))) <= 2
            self.raise_alert("identity", v, 1 if slip else 3, f"IMO number changed from {p[0]} to {p[1]}",
                             {"old": p[0], "new": p[1], "since": p[2], "note": "The two numbers differ by a digit or two, so this may be a typing correction" if slip else "An IMO number belongs to a hull for life, so a lasting change means one of the two is wrong or false"})
        if old_name and v.name and old_name != v.name:
            self._identity(v, now, "name", old_name, v.name)
        if v.imo and valid_imo(v.imo):
            m = self.f.by_imo.get(v.imo)
            o = self.f.v.get(m) if m and m != v.mmsi else None
            if o and now - o.ts < 3600 and now - v.ts < 3600 and o.lat is not None and v.lat is not None and nm(o.lat, o.lon, v.lat, v.lon) > 5:      # closer than that: one ship with two sets
                flips = any(m in self.imo and not self.imo[m][2] for m in (v.mmsi, o.mmsi))
                self.raise_alert("identity", v, 1 if flips else 3 if v.name == o.name else 2, f"IMO {v.imo} also broadcast by MMSI {o.mmsi}",
                                 {"imo": v.imo, "other_name": o.name, "apart_nm": round(nm(o.lat, o.lon, v.lat, v.lon)),
                                  "note": "One of the two alternates between IMO numbers, so a wrongly programmed set is likely" if flips else "Both send the same name too, as when a ship takes another's identity" if v.name == o.name
                                  else "The names differ, so one of the two is probably sending a wrong number"}, other=o, cooldown=7 * 86400)
        if (was := self.back.get(v.mmsi, (0, 0))[1]) and v.draught and abs(v.draught - was) >= max(.5, .08 * was):
            del self.back[v.mmsi]
            self._mark(v, "dark", now, 3)
            self._later(self._reloaded, v.mmsi, was, v.draught)

    def _reloaded(self, mmsi, was, draught):
        """The draught changed across a gap that was already hard to explain."""
        if r := db.read("SELECT id FROM alerts WHERE mmsi=? AND type='dark' ORDER BY id DESC LIMIT 1", (mmsi,)):
            self.close(r[0]["id"], f"Draught changed from {was:g} to {draught:g} m across the gap: cargo may have been moved while it was silent, or the crew corrected the figure", severity=3, extra={"draught_after": draught})

    def _identity(self, v, now, field, old, new):
        """Log a change once: sets that flip between two values would otherwise fill the table."""
        k = ("log:" + field, v.mmsi, hash((str(old), str(new))))
        if now - self.recent.get(k, 0) < 7 * 86400: return
        self.recent[k] = now
        self._later(db.write, "INSERT INTO identity(mmsi,ts,field,old,new) VALUES(?,?,?,?,?)", (v.mmsi, now, field, str(old), str(new)))

    def on_position(self, v, prev_ts, now, prev=None):
        """prev: (lat, lon, sog) of the report before."""
        if v.mmsi >= 900_000_000:
            if v.nav == 14:
                kind = {970: "AIS-SART", 972: "Man-overboard beacon", 974: "EPIRB"}[v.mmsi // 1_000_000]
                self.raise_alert("distress", v, 4, f"{kind} transmitting", {"note": "Often a test or accidental activation. Rescue services are the authority."})
            return
        k, moving = now // SLOT, (v.sog or 0) >= 3
        v.seen = (v.seen << min(64, k - prev_ts // SLOT) | 1) & 0xFFFFFFFF if prev_ts and v.seen else 1
        if v.klass == "A" and moving:
            self.base.moved((prev_ts, prev[0], prev[1]) if prev and prev_ts and (prev[2] or 0) >= 3 else None, v.lat, v.lon, now)
        v.lost = 0
        if v.mmsi in self.gaps: self._gap_closed(v, now, v.lat, v.lon, v.sog, v.draught, v.nav)
        if self.zones: self._zones(v, now)
        if v.listing and (m := self.f.match(v)) and m["match"] == "imo" and "sanction" in m["risk"].split(";"):
            area = next((k for k, b in AREAS.items() if in_box(v.lat, v.lon, b)), None)
            if area: self.raise_alert("listed", v, 1, f"In {area}. IMO {v.imo} matches {m['name']}", {"destination": v.dest, "datasets": m["datasets"]}, cooldown=14 * 86400)
        if v.mmsi in self.f.watch and prev_ts and now - prev_ts > 6 * 3600:
            self.raise_alert("watch", v, 1, f"Back on AIS after {(now - prev_ts) / 3600:.0f} h", {"label": self.f.watch[v.mmsi]})

        # stops, which teach where ships wait (v.stop is negative once counted)
        if (v.sog or 0) >= 2: v.stop = 0
        elif not v.stop: v.stop = now
        elif v.stop > 0 and now - v.stop > 3600 and v.klass == "A": self.base.stopped(v.lat, v.lon); v.stop = -v.stop

        # staying around one point
        if not v.a_ts or nm(v.a_lat, v.a_lon, v.lat, v.lon) > settings.loiter_radius_nm:
            v.a_lat, v.a_lon, v.a_ts = v.lat, v.lon, now
        elif now - v.a_ts > settings.loiter_hours * 3600 and v.type in (1, 2) and v.length >= 100 and v.nav not in STATED and (v.sog or 0) < 5 and shore_nm(v.lat, v.lon) >= 12:
            # Merchant ships wait near ports for hours every day; far from any port, or for a ship of interest, less is needed.
            need = 1 if v.risk >= 35 else 4 if nearest_port(v.lat, v.lon)[1] < 45 else 1.5
            if now - v.a_ts > need * settings.loiter_hours * 3600 and (n := self.base.waiting(v.lat, v.lon)) < WAITING + 1:             # its own stop is one of them
                self.raise_alert("loiter", v, 1, f"Within {settings.loiter_radius_nm} NM for {(now - v.a_ts) / 3600:.1f} h, away from known waiting areas",
                                 {"since": v.a_ts, "shore_nm": shore_nm(v.lat, v.lon), "stops_nearby": round(n), "note": "Few or no other ships have stopped here recently. Waiting for orders, repairs and weather are common reasons."}, cooldown=7 * 86400)
        self._over_cable(v, now)

    def _over_cable(self, v, now):
        """Note time spent slow over a cable corridor offshore; cable_facts() then judges what the ship did there."""
        special = v.type in (0, 6, 9, 10) and flag_of(v.mmsi) in settings.watch_flags.split(",")       # survey ships of watch-list flags
        if v.klass != "A" or not (v.type in (1, 2) or special) or v.nav in (*STATED, 3, 7) or v.sog is None or v.sog >= 6 or not on_cable(v.lat, v.lon) or shore_nm(v.lat, v.lon) < 12:
            if v.slow_ts and now - abs(v.slow_ts) > 6 * 3600 or (v.sog or 0) >= 9: v.slow_ts = 0
            return
        if not v.slow_ts: v.slow_ts = now
        elif v.slow_ts > 0 and now - v.slow_ts > settings.cable_minutes * 60 and self.base.waiting(v.lat, v.lon) < WAITING:
            v.slow_ts = -v.slow_ts           # judged once per episode
            self.raise_alert("cable", v, 1, "Unusual movement over a cable corridor", {"since": -v.slow_ts, "nav": v.nav}, cooldown=3 * 86400)

    def cable_facts(self, a) -> bool:
        """Judge a slow ship by its track of the last six hours; fills in the alert, False when it is ordinary slow traffic. Runs in a thread."""
        t = thin(self.f.track(a[3], a[0] - 6 * 3600, a[0] + 60))
        if len(t) < 6: return False
        d, slow, before = a[9], [p for p in t if p[0] >= a[9]["since"]], sorted(p[3] for p in t if p[0] < a[9]["since"] and p[3] is not None)
        if len(slow) < 2 or not (near := cables_near(t)): return False
        name, dist, most = max(near, key=lambda x: (x[2], -x[1]))                    # the cable crossed most often
        run, made = sum(nm(*p[1:3], *q[1:3]) for p, q in zip(slow, slow[1:])), nm(*slow[0][1:3], *slow[-1][1:3])
        cruise, pace, turns = before[len(before) // 2] if len(before) >= 4 else 0, made / max(.25, (slow[-1][0] - slow[0][0]) / 3600), reversals(t)
        d.update(cable=name, distance_nm=round(dist, 1), crossings=most, course_reversals=turns, note="Public cable routes are indicative, not surveyed positions. Waiting for a berth, weather and engine trouble are common reasons.")
        if most >= 3 and turns >= 2: what = f"Crossed {name} {most} times in 6 h with {turns} reversals of course"
        elif most and cruise >= 8 and 2.5 <= pace <= .6 * cruise and made >= 4 and made > .85 * run and nearest_port(a[6], a[7])[1] > 30:
            what = f"Slowed from {cruise:.0f} to {pace:.0f} kn on a steady course across {name}"
        elif most and .4 <= pace <= 2.5 and made > 2: what = f"Drifting across {name} at {pace:.1f} kn while reporting under way"
        else: return False
        a[2], a[8] = 1 + (d["risk"] >= 35 or flag_of(a[3]) in settings.watch_flags.split(",")) + (d["risk"] >= 50), what
        return True

    def _zones(self, v, now):
        inside = {z["id"] for z in self.zones if z["box"][0] <= v.lat <= z["box"][2] and z["box"][1] <= v.lon <= z["box"][3] and in_polygon(v.lat, v.lon, z["ring"])}
        was, v.zones = v.zones, inside
        if was is None or was == inside: return
        for z in self.zones:
            a, b = z["id"] in was, z["id"] in inside
            if a == b or (z["typeset"] and v.type not in z["typeset"]) or (z["listed_only"] and v.risk < 50): continue
            if (b and z["on_enter"]) or (a and z["on_exit"]):
                self.raise_alert("zone", v, z["severity"], f"{'Entered' if b else 'Left'} {z['name']}", {"zone": z["name"]}, cooldown=3600, key=z["id"] * 2 + b)

    # ------------------------------------------------------------------ silence
    def path(self, v, now):
        """[(slot, lat, lon)] where a silent ship should have been in each complete slot since, or None if it may simply have
        left the analysed area or closed the coast on any course within 20 degrees of its last one."""
        boxes = SOURCE_BOXES.get(v.src)
        inside = lambda p: shore_nm(*p) >= 5 and (not boxes or any(in_box(*p, b) for b in boxes))
        if not all(inside(dead_reckon(v.lat, v.lon, v.cog + d, v.sog * (now - v.ts) / 3600)) for d in (-20, 0, 20)): return None
        out = [(k, *dead_reckon(v.lat, v.lon, v.cog, v.sog * ((k + .5) * SLOT - v.ts) / 3600)) for k in range(v.ts // SLOT + 1, now // SLOT - 1)]
        return out if all(inside(p[1:]) for p in out) else None

    def sweep_gaps(self, now):
        """Keeps the count of ships that should have been heard, and turns silences that reception does not explain into alerts."""
        quiet, over = [], defaultdict(dict)
        for v in self.f.v.values():
            silent = now - v.ts
            if silent < 2 * SLOT or silent > KEEP * SLOT or v.klass != "A" or (v.sog or 0) < 4 or v.cog is None or v.n < 3: continue
            if not (p := self.path(v, now)): continue
            quiet.append((v, p))
            for k, la, lo in p: c = rcell(la, lo); over[k][c] = over[k].get(c, 0) + 1
        self.base.over = over
        for v, p in quiet:
            silent, s = now - v.ts, self.f.sources.get(v.src)
            if silent < settings.gap_minutes * 60: continue
            if not s or not s["up"] or now - s["last"] > 1500 or v.ts < s["since"] + 1800: continue        # our own outage
            if not v.lost: v.lost = 1; self.base.lost(v.lat, v.lon)
            if v.mmsi not in self.gaps:
                if not self._matters(v) or shore_nm(v.lat, v.lon) < 10 or (v.seen & 0xFFF).bit_count() < 9: continue            # heard in 9 of the 12 quarter hours before
                self.gaps[v.mmsi] = {"id": None, "ts": v.ts, "lat": v.lat, "lon": v.lon, "sog": v.sog, "cog": v.cog, "draught": v.draught, "firm": False,
                                     "facts": {"last_seen": v.ts, "cog": v.cog, "draught": v.draught, "reports_before": v.n, "shore_nm": shore_nm(v.lat, v.lon)}}
            g = self.gaps[v.mmsi]
            if not g.get("facts") or g.get("told"): continue
            if not g["firm"] and (why := self.unexplained(v, p, quiet)):
                g["firm"] = True; g["facts"] |= why | {"expected": [round(x, 3) for x in p[-1][1:]]}
                self.spots = [x for x in self.spots if now - x[0] < 2 * 86400 and x[1] != v.mmsi] + [(now, v.mmsi, round(v.lat, 3), round(v.lon, 3))]
            # In December 2026 nine such silences in ten ended in plain sailing, so only ships already of interest are reported
            # while still silent. The rest wait in memory and are reported if they come back in a way that does not add up, or
            # are still missing after six hours when they should not have left the area yet.
            if g["firm"] and (v.risk >= 35 or v.mmsi in self.f.watch or silent > 6 * 3600 and self.base.surprise(p)[0] > 3 * UNLIKELY and self._habit(v.mmsi, v.lat, v.lon) < HABIT): self._gap(v, now, p)

    def _habit(self, mmsi, lat, lon):
        """Other ships that also vanished within 15 NM in the last two days: a hole the reception counts have not caught."""
        return sum(1 for x in self.spots if x[1] != mmsi and nm(lat, lon, *x[2:]) < 15)

    def _gap(self, v, now, p):
        g = self.gaps[v.mmsi]
        g["told"] = True
        g["facts"]["expected"] = [round(x, 3) for x in p[-1][1:]]
        self.raise_alert("dark", v, 1, f"Silent {span(now - g['ts'])} while under way at {g['sog']:.0f} kn where ships are normally heard", g["facts"], cooldown=24 * 3600)

    def _matters(self, v):
        """Merchant ships of 90 m and more, sea-going fishing vessels, and anything already of interest. Smaller craft drop out all the time."""
        return v.type in (1, 2) and v.length >= 90 or v.type == 4 and v.length >= 40 or v.risk >= 35 or v.mmsi in self.f.watch

    def unexplained(self, v, path, quiet=()):
        """The reasons this silence is not just reception, or None."""
        if not path or self.base.loss(v.lat, v.lon) > EDGE: return None
        if sum(1 for w, _ in quiet if w is not v and abs(w.ts - v.ts) < 1200 and nm(v.lat, v.lon, w.lat, w.lon) < 25) > 1: return None     # several at once: a receiver
        s, there, missed = self.base.surprise(path)
        if s < UNLIKELY or there < 5 or missed > there / 3: return None
        return {"heard_before": f"{(v.seen & 0xFFF).bit_count()} of the 12 quarter hours before", "others_heard": there, "others_missed": missed, "usually_heard": round(sum(self.base.usual(a, b) for _, a, b in path) / len(path), 2),
                "note": f"Along its expected path, other ships were heard {there} times and missed {missed} times in the same quarter hours. A failed transmitter or a sharp turn are still possible."}

    def _gap_closed(self, v, now, lat, lon, sog, draught, nav):
        """Heard again: grade the gap by whether the time and place fit plain sailing."""
        g = self.gaps.pop(v.mmsi)
        if g.get("told") and g["id"] is None: return self._forget(v.mmsi, "dark")               # back before the alert was written: store() drops it
        hours, d, was = (now - g["ts"]) / 3600, nm(g["lat"], g["lon"], lat, lon), g["sog"] or 1
        pace = min(was, sog) if (sog or 0) >= 5 else was
        spare = hours - d / max(4, pace)
        off = nm(*dead_reckon(g["lat"], g["lon"], g["cog"], d), lat, lon) if g.get("cog") is not None else None
        resting = (sog or 0) < 2 and (nav in STATED or self.base.waiting(lat, lon) >= WAITING or shore_nm(lat, lon) < 5)
        port, away = min((nearest_port(lat, lon), nearest_port(g["lat"], g["lon"])), key=lambda p: p[1])
        self.held = [h for h in self.held if now - h[0] < 86400]
        crowd = sum(1 for h in self.held if h[1] != v.mmsi and nm(lat, lon, *h[2:]) < 90)
        facts = {"gap_hours": round(hours, 1), "reappeared": [lat, lon], "moved_nm": round(d, 1), "unaccounted_hours": round(max(0, spare), 1), "off_line_nm": off and round(off, 1)}
        stark = spare >= 5 and spare >= .6 * hours                         # most of a long gap spent going nowhere: weather and slow sailing do not do that
        odd = stark or spare >= 3 and spare >= .35 * hours and g.get("firm", True)
        if odd: self.held.append((now, v.mmsi, lat, lon))
        grade, verdict = 0, "explained"
        if not odd: note = f"Heard again after {hours:.1f} h, {d:.0f} NM on, which fits normal sailing: most likely a reception gap"
        elif hours > 30 or hours > 18 and d > 30: verdict, note = "unverified", f"Heard again after {hours:.0f} h. It may have left the analysed area in between, so nothing can be concluded"
        elif resting: note = f"Heard again after {hours:.1f} h at rest near {port}: it most likely anchored or berthed while out of reception"
        elif away <= min(20, spare * was / 2) and not self._heard_in_port(port): verdict, note = "unverified", f"Heard again after {hours:.1f} h with {spare:.1f} h unaccounted for, but {port} is {away:.0f} NM away, close enough for a port call"
        elif crowd >= 2 and not stark: verdict, note = "unverified", f"Heard again after {hours:.1f} h, slower than expected, but {crowd} other ships near here also took longer than expected that day: weather or traffic is likely"
        else:
            habit = self._habit(v.mmsi, g["lat"], g["lon"])
            grade, verdict, note = 1 if habit >= HABIT and not stark or not g.get("firm", True) else 2, None, f"Heard again after {hours:.1f} h only {d:.0f} NM away: {spare:.1f} h are not explained by the distance covered"
            if met := self._listed_near([(g["lat"], g["lon"]), (lat, lon)], v, g["ts"], now):
                grade = 3; note += f". {met.name}, a sanctioned ship, was slow or stopped within 6 NM"; facts["near_listed"] = met.name
            if habit >= HABIT: note += f". {habit} other ships also went silent near here within two days, so reception is part of the explanation"
            if not g.get("firm", True): note += ". Reception here is uneven, so part of the silence may be ours"
            if v.risk >= 50: grade = 3
        if not verdict: self.back[v.mmsi] = (now, g["draught"])
        if g["id"] is None:
            if not verdict: self.raise_alert("dark", v, min(grade, 2) if v.risk >= 50 else grade, f"Silent {hours:.1f} h, then heard only {d:.0f} NM away: {spare:.1f} h unaccounted for", g["facts"] | facts | {"outcome": note} | {"ended": now}, cooldown=24 * 3600, at=(g["lat"], g["lon"]))
            return
        if verdict: self._forget(v.mmsi, "dark")
        else: self._mark(v, "dark", int(time.time()), grade)
        self._later(self.close, g["id"], note, verdict, grade, now, facts)

    def _heard_in_port(self, name):
        """Ships at rest in that port are normally heard, so a call there would have shown."""
        return any(p[0] == name and self.base.waiting(p[1], p[2]) >= WAITING for p in ports())

    def _listed_near(self, spots, v, t0, t1):
        """A sanctioned ship lying slow or stopped within 6 NM of where the gap began or ended. One sailing past means nothing."""
        return next((w for w in self.f.v.values() if w is not v and w.listing and w.lat is not None and (w.sog or 0) < 4 and t0 <= w.ts <= t1 + 3600 and any(nm(*s, w.lat, w.lon) < 6 for s in spots)
                     and (m := self.f.match(w)) and m["match"] in FIRM and "sanction" in m["risk"].split(";")), None)

    # ------------------------------------------------------------------ side by side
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
                    if v.mmsi >= w.mmsi or 2 not in (v.type, w.type) or (d := nm(v.lat, v.lon, w.lat, w.lon)) > settings.sts_distance_nm: continue
                    k = (v.mmsi, w.mmsi)
                    seen.add(k)
                    p = self.pairs.setdefault(k, [now, now, d, d]); p[1:] = now, min(p[2], d), max(p[3], d)
                    if now - p[0] >= settings.sts_minutes * 60 and p[3] - p[2] < .12: self._alongside(v, w, p, now)
        for k in [k for k, p in self.pairs.items() if k not in seen and now - p[1] > 1800]: del self.pairs[k]

    def _alongside(self, v, w, p, now):
        """Two ships held a steady distance. Usual at anchorages and terminals, so there only a listed ship makes it a lead."""
        hot, usual = max(v.risk, w.risk) >= 50, self.base.waiting(v.lat, v.lon) >= 2 * WAITING
        small, large = sorted((v.length, w.length))
        if usual and not hot: return
        supply = small < 110 and large > small * 1.3
        self.raise_alert("sts", v, 1 if supply or usual else 2, f"Alongside {w.name or w.mmsi} for {span(now - p[0])}, {shore_nm(v.lat, v.lon)} NM offshore",
                         {"since": p[0], "with": w.name, "with_type": TYPES[w.type], "with_risk": w.risk, "shore_nm": shore_nm(v.lat, v.lon), "distance_nm": round(p[2], 2),
                          "note": "The smaller ship is of a usual size for a bunker or supply tanker" if supply else "At a known waiting area, where transfers are routine; raised because a listed ship is involved" if usual
                          else "Steady separation outside known waiting areas. Transfers at sea are legal unless the cargo or a party is not."}, other=w, cooldown=3 * 86400)

    # ------------------------------------------------------------------ upkeep
    def interference(self):
        """One-degree cells (south-west corner) centred where positions of several ships jumped in the last six hours."""
        now = time.time()
        return [{"lat": j["lat"] - .5, "lon": j["lon"] - .5, "n": len({x[1] for x in list(self.jumps) if x[1] in j["ships"] and now - x[0] < 6 * 3600})} for j in list(self.jams) if now - j["ts"] < 6 * 3600]

    async def tick(self, now):
        """Slow upkeep, called every few minutes; each part keeps its own pace."""
        def due(job, every):
            if now - self.done[job] < every: return False
            self.done[job] = now
            return True
        if due("jams", 900):
            for j in list(self.jams):
                if j["id"]: self._later(self._jam_state, j | {"ships": set(j["ships"])}, now)
                if now - j["ts"] > 86400: self.jams.remove(j)
        if due("prune", 900):
            self.base.prune(now)
            self.recent = {k: t for k, t in self.recent.items() if now - t < 30 * 86400}
            self.back = {m: b for m, b in self.back.items() if now - b[0] < 12 * 3600}
            for m, g in list(self.gaps.items()):
                if now - g["ts"] > 48 * 3600:                                    # no longer worth waiting for
                    del self.gaps[m]
                    if g["id"]: self._forget(m, "dark"); self._later(self.close, g["id"], "Not heard again within two days. It may have left the analysed area or switched off; nothing more can be concluded from AIS alone", "unverified")
        if due("stale", 3600): self._later(self._stale, now)
        if due("rescore", 6 * 3600):                                              # points fade with age
            for v in list(self.f.v.values()):
                if v.events: self.f.rescore(v)
        if due("save", 3600) and self.base.slots:
            day = int(now // 86400)
            if self.day and day > self.day: self.base.fade()
            self.day = day
            self._later(db.write, "INSERT OR REPLACE INTO baseline VALUES(1,?,?)", (now, self.base.dump()))
            self._later(db.set, "lost_spots", self.spots)

    def _stale(self, now):
        """Close what nobody took up and nothing new happened to, so that the open list stays a list of live leads."""
        for a in db.read("SELECT id,severity,max(ts,coalesce(updated,0)) t FROM alerts WHERE status='open' AND assignee IS NULL AND disposition IS NULL AND ts<?", (now - 86400 * min(STALE.values()),)):
            days = STALE.get(a["severity"], 30)
            if now - a["t"] > days * 86400: self.close(a["id"], f"Closed automatically: nobody took it up in {days} days and nothing new happened. It was not checked", "")

    def _jam_state(self, j, now):
        title, facts = self._jam_text(j)
        db.write("UPDATE alerts SET title=?,lat=?,lon=? WHERE id=? AND status!='closed'", (title, j["lat"], j["lon"], j["id"]))
        over = now - j["ts"] > 86400
        self.close(j["id"], "No further jumps for a day" if over else None, "explained" if over else None, ended=j["ts"] if over else None, extra=facts)

    # ------------------------------------------------------------------ first start on an existing database
    def study(self, now, days=4) -> Baseline:
        """Learn reception and waiting areas from stored tracks, so a new server does not start blind. Runs in a thread, yielding often."""
        b, last, klass = Baseline(), {}, {v.mmsi: v.klass for v in list(self.f.v.values())}
        first = (now - days * 86400) // 900
        feed = lambda la, lo: next((n for n, bs in SOURCE_BOXES.items() if any(in_box(la, lo, x) for x in bs)), None)

        def ended(p):
            """The report p was the last for a long time: count it as lost if the ship should still have been in the area."""
            if (p[3] or 0) < 4 or p[4] is None or not (n := feed(p[1], p[2])): return
            to = dead_reckon(p[1], p[2], p[4], p[3] * 1.5)
            if shore_nm(*to) >= 5 and any(in_box(*to, x) for x in SOURCE_BOXES[n]): b.lost(p[1], p[2])
        for k in range(first, now // 900 + 1):
            for r in db.read("SELECT mmsi,data FROM tracks WHERE bucket=?", (k,)):
                m = r["mmsi"]
                if klass.get(m) != "A": continue
                for p in unpack(r["data"]):
                    q = last.get(m)
                    since = q[5] if q else 0
                    if (p[3] or 0) >= 3: b.moved(q[:3] if q and (q[3] or 0) >= 3 else None, p[1], p[2], p[0])
                    if (p[3] or 0) >= 2: since = 0
                    elif not since: since = p[0]
                    elif since > 0 and p[0] - since > 3600: b.stopped(p[1], p[2]); since = -since
                    if q and p[0] - q[0] > 5400: ended(q)
                    last[m] = (*p, since)
            time.sleep(.004)
        for p in last.values():
            if now - p[0] > 5400: ended(p)
        b.prune(now)
        return b

    def retriage(self, now):
        """Judge the open alerts of the first version, which had looser rules, by today's. Runs in a thread, once."""
        size = {r["mmsi"]: r["length"] or 0 for r in db.read("SELECT mmsi,length FROM vessels")}
        rows = db.read("SELECT * FROM alerts WHERE status='open' AND assignee IS NULL AND disposition IS NULL AND type IN ('dark','loiter','cable','sts','jump','identity') AND mmsi IS NOT NULL")
        jumps = [(a["mmsi"], a["lat"], a["lon"]) for a in rows if a["type"] == "jump"]
        n = 0
        for a in rows:
            d = json.loads(a["details"] or "{}")
            why = self._second_look(a, d, size.get(a["mmsi"], 0), jumps, now)
            if why: n += 1; self.close(a["id"], why[1], why[0])
            time.sleep(.002)
        log.info("looked again at %d open alerts, closed %d", len(rows), n)

    def _second_look(self, a, d, length, jumps, now):
        """(disposition, reason) when an old alert does not hold up, else None."""
        k, lat, lon = a["type"], a["lat"], a["lon"]
        if d.get("outcome"): return None
        if k == "dark":
            hours, moved, sog = d.get("gap_hours"), d.get("moved_nm"), max(4, d.get("sog") or 4)
            if hours is None: return "unverified", "The ship was not heard here again, and reception at the time can no longer be checked"
            spare = hours - moved / sog
            if spare < max(3, .35 * hours): return "explained", f"Heard again after {hours:g} h, {moved:.0f} NM on, which fits normal sailing: most likely a reception gap"
            if length < 90 or hours > 30 or self.base.loss(lat, lon) > EDGE or self.base.usual(lat, lon) < .6 or nearest_port(*d["reappeared"])[1] < 15 or spare < .6 * hours:
                return "unverified", "Not enough to go on. Reception here is patchy, or a port call or slow sailing would explain it"
        elif k == "loiter":
            if (n := self.base.waiting(lat, lon)) >= WAITING: return "explained", f"Ships stopped here about {n:.0f} times in recent days: a known waiting area"
            if length < 100 or nearest_port(lat, lon)[1] < 45: return "explained", "A few hours of waiting near a port is ordinary"
        elif k == "cable":
            if self.base.waiting(lat, lon) >= WAITING or d.get("nav") in (*STATED, 3): return "explained", "The ship was at anchor, working, or in a known waiting area"
            b = [a["ts"], k, a["severity"], a["mmsi"], None, a["name"], lat, lon, a["title"], dict(d, risk=d.get("risk", 0))]
            if not self.cable_facts(b): return "explained", "Its track shows ordinary slow sailing, without drifting, repeated crossings or a marked slowdown on the cable"
            db.write("UPDATE alerts SET title=?,severity=?,details=? WHERE id=?", (b[8], b[2], json.dumps(b[9]), a["id"]))
        elif k == "sts":
            if self.base.waiting(lat, lon) >= 2 * WAITING and (d.get("risk") or 0) < 50: return "explained", "At a busy anchorage or terminal, where ships lie side by side every day"
        elif k == "jump":
            if len({m for m, la, lo in jumps if nm(lat, lon, la, lo) < 2 * JAM_NM}) >= JAM_SHIPS: return "explained", "Positions of several ships jumped in this area: satellite navigation interference, not this ship"
        elif a["title"].startswith("IMO number changed") and db.read("SELECT 1 FROM identity WHERE mmsi=? AND field='imo' AND new=? AND ts>?", (a["mmsi"], str(d.get("old")), a["ts"])):
            return "explained", "The number changed back: two transmitters sharing one MMSI or a set being programmed"

    async def prepare(self):
        """One-off work when this version first meets an existing database."""
        now = int(time.time())
        if not self.base.slots:
            b, live = await asyncio.to_thread(self.study, now), self.base
            b.hits = live.hits                                    # what was heard while we studied
            self.base = b
            log.info("learned reception in %d cells and %d stopping places", len(b.rx), len(b.stops))
        if await asyncio.to_thread(db.get, "alert_rules") != RULES:
            await asyncio.to_thread(self.retriage, now)
            await asyncio.to_thread(db.set, "alert_rules", RULES)
            self.gaps = {m: g for m, g in self.gaps.items() if now - g["ts"] < 48 * 3600 and not g["id"]}
            self.f.set_events(await asyncio.to_thread(self.f.read_events))
            for v in list(self.f.v.values()): self.f.rescore(v)

    async def stop(self):
        """Nothing raised or learned is lost on a restart."""
        await self.flush()
        if self.base.slots:
            await asyncio.to_thread(db.write, "INSERT OR REPLACE INTO baseline VALUES(1,?,?)", (int(time.time()), self.base.dump()))
            await asyncio.to_thread(db.set, "lost_spots", self.spots)

    async def run(self):
        tries = 3                      # a disk that was full or busy for a moment must not leave us without a baseline until the next restart
        while True:
            if tries:
                try: await self.prepare(); tries = 0
                except Exception: log.exception("could not prepare"); tries -= 1
            await asyncio.sleep(180)
            try:
                now = int(time.time())
                self.sweep_gaps(now)
                await asyncio.sleep(0)
                self.sweep_pairs(now)
                await self.tick(now)
            except Exception:
                log.exception("sweep failed")
