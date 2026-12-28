"""In-memory picture of the world's traffic, fed by AIS, backed by SQLite.

Everything here runs on the event loop thread; only database work goes to other threads.
"""

import asyncio
import json
import logging
import struct
import time
from bisect import bisect
from functools import lru_cache

from config import settings
from database import db
from ingestion import openwaters
from ingestion.ais import sane
from detection import risk
from ontology.geo import in_box, nm
from ontology.entities import match_kind, merge_listings
from ontology.models import AREAS, Vessel, valid_imo

log = logging.getLogger("fleet")
POINT = struct.Struct("<IiiHH")      # ts, lat*1e5, lon*1e5, sog*10, cog*10 (65535 = unknown)
LIVE = struct.Struct("<IiiHHBBH")    # mmsi, lat, lon, sog*10, heading, type, risk, age in minutes
BUCKET = 900
MOST = 60000                         # ships held at once, three times the usual number: false identities are free to broadcast and memory is not


def pack(ts, lat, lon, sog, cog):
    return POINT.pack(int(ts), round(lat * 1e5), round(lon * 1e5), 65535 if sog is None else round(sog * 10), 65535 if cog is None else round(cog * 10))


def unpack(blob):
    for ts, la, lo, s, c in POINT.iter_unpack(blob):
        yield ts, la / 1e5, lo / 1e5, None if s == 65535 else s / 10, None if c == 65535 else c / 10


def norm(s):
    return "".join(c for c in (s or "").upper() if c.isalnum())


class Fleet:
    def __init__(self):
        self.v: dict[int, Vessel] = {}
        self.by_imo: dict[int, int] = {}
        self.listings: dict[str, dict] = {}
        self.l_imo: dict[int, str] = {}
        self.l_mmsi: dict[int, str] = {}
        self.watch: dict[int, str] = {}
        self.hazards: list[dict] = []
        self.exposure: dict[int, dict] = {}      # IMO -> {points, reason}, set by detection.links
        self.engine = None
        self.sources: dict[str, dict] = {}       # feed name -> {up, since, last, error, n}
        self.watch_changed = asyncio.Event()
        self.total, self.started = 0, time.time()

    # ---------------------------------------------------------------- loading
    def load(self):
        now = int(time.time())
        for r in db.read("SELECT * FROM vessels WHERE ts>?", (now - max(48, settings.live_hours) * 3600,)):
            v = Vessel(r["mmsi"])
            for k in Vessel.PERSIST: setattr(v, k, r[k])
            self.v[v.mmsi] = v
            if v.imo: self.by_imo[v.imo] = v.mmsi
        self.load_events()
        self.watch = {r["mmsi"]: r["label"] for r in db.read("SELECT mmsi,label FROM watch")}
        self.set_listings(db.read("SELECT * FROM listings"))
        log.info("loaded %d vessels, %d listings", len(self.v), len(self.listings))

    def load_events(self): self.set_events(self.read_events())

    def read_events(self, mmsi=None):
        """Alerts of the last 30 days that still count: [(mmsi, type, newest, highest severity)]"""
        q = f"SELECT {{0}} m,type,max(ts) t,max(severity) s FROM alerts WHERE {{0}} IS NOT NULL AND ts>? AND coalesce(disposition,'') NOT IN ({','.join('?' * len(risk.SETTLED))})" + (" AND {0}=?" if mmsi else "") + " GROUP BY 1,2"
        a = (int(time.time()) - 30 * 86400, *risk.SETTLED) + ((mmsi,) if mmsi else ())
        return db.read(q.format("mmsi"), a) + db.read(q.format("mmsi2"), a)

    def set_events(self, rows):
        found = {}
        for r in rows:
            e, g = found.setdefault(r["m"], ({}, {}))
            e[r["type"]], g[r["type"]] = max(r["t"], e.get(r["type"], 0)), max(r["s"] or 1, g.get(r["type"], 0))
        for v in list(self.v.values()): v.events, v.grade = found.get(v.mmsi, (None, None))

    def set_listings(self, rows):
        rows = merge_listings(rows)          # one record per ship, whichever authorities list it
        by_id = {r["id"]: r for r in rows}
        self.listings = self.listings | by_id             # threads may be reading: never let an index point at a missing row
        self.l_imo, self.l_mmsi = {r["imo"]: r["id"] for r in rows if r["imo"]}, {m: r["id"] for r in rows for m in r["numbers"]}
        self.listings = by_id
        for v in list(self.v.values()): self.rescore(v)

    def match(self, v):
        """Listing for a vessel. IMO is firm unless the sender is plainly another ship; MMSI is firm only if the name agrees (MMSIs get reassigned)."""
        if v.imo and (r := self.listings.get(self.l_imo.get(v.imo))): return r | {"match": match_kind(v, r, self.v.get(self.by_imo.get(v.imo)))}
        if r := self.listings.get(self.l_mmsi.get(v.mmsi)):
            if v.imo and r["imo"] and v.imo != r["imo"] and valid_imo(v.imo):
                return None          # same MMSI, provably a different hull
            n = norm(v.name)
            same = n and (n == norm(r["name"]) or n in [norm(a) for a in (r["aliases"] or "").split(";")])
            return r | {"match": "mmsi+name" if same else "mmsi"}
        return None

    def rescore(self, v):
        m = self.match(v)
        v.listing = m["id"] if m else None
        v.risk, factors = risk.score(v, m, self.exposure.get(v.imo) if v.imo and not (m and m["match"] == "imo?") else None)
        return m, factors

    # ---------------------------------------------------------------- live feed
    @property
    def connected(self): return any(s["up"] for s in self.sources.values())

    @property
    def last_msg(self): return max((s["last"] for s in self.sources.values()), default=0)

    def feed(self, name):
        """(on_message, on_state) callbacks for one named source."""
        s = self.sources[name] = {"up": False, "since": 0, "last": 0, "error": "Connecting", "n": 0}

        def on_state(up, err):
            now = int(time.time())
            if up and not s["up"] and now - s["last"] > 1500: s["since"] = now     # brief reconnects do not reset coverage
            s["up"], s["error"] = up, err

        def on_message(r):
            s["last"], s["n"] = int(time.time()), s["n"] + 1
            self.on_message(r, name)
        return on_message, on_state

    def on_message(self, r, src="test"):
        if not (r := sane(r)): return
        now = r["ts"]          # when the ship was heard; feeds can lag by minutes
        wall = int(time.time())
        if now > wall + 300: return
        self.total += 1
        v = self.v.get(r["mmsi"])
        if v is None:
            if len(self.v) >= MOST: return
            v = self.v[r["mmsi"]] = Vessel(r["mmsi"])
            v.first_seen = now
            self.rescore(v)
        if r["kind"] == "pos" and now <= v.ts: return        # late or repeated
        v.dirty, v.src, v.via, v.rx = True, src, r.get("via"), wall
        (self._static if r["kind"] == "static" else self._position)(v, r, now)

    def _static(self, v, r, now):
        old_imo, old_name = v.imo, v.name
        for k in ("name", "callsign", "type", "length", "beam", "draught", "dest", "eta"):
            if r.get(k): setattr(v, k, r[k])
        v.klass = r["klass"]
        if r.get("imo"): v.imo = r["imo"]
        first = not v.static_ts
        v.static_ts = max(now, v.static_ts)
        if v.imo != old_imo or v.name != old_name or first: self.rescore(v)
        if self.engine: self.engine.on_static(v, old_imo, old_name, now)          # before the index forgets who sent this IMO number last
        if v.imo: self.by_imo[v.imo] = v.mmsi

    def _position(self, v, r, now):
        if not v.name and r["name"]:
            v.name = r["name"]
            if v.mmsi in self.l_mmsi: self.rescore(v)
        prev_ts, prev = v.ts, (v.lat, v.lon, v.sog) if v.lat is not None else None
        if self.engine and not self.engine.accept(v, r, now):
            return
        v.lat, v.lon, v.sog, v.cog, v.hdg, v.ts = r["lat"], r["lon"], r["sog"], r["cog"], r["hdg"], now
        if r["nav"] is not None: v.nav = r["nav"]
        if not v.static_ts: v.klass = r["klass"]
        v.n += 1
        if prev_ts and now > prev_ts: v.interval += 0.2 * (min(3600, now - prev_ts) - v.interval)
        self._track(v, now)
        if self.engine: self.engine.on_position(v, prev_ts, now, prev)

    def _track(self, v, now):
        """Keep the shape of a track, not every message."""
        p = v.pt
        if p:
            dt, d = now - p[0], nm(p[1], p[2], v.lat, v.lon)
            turn = abs(((v.cog or 0) - p[3] + 180) % 360 - 180) if v.cog is not None and p[3] is not None else 0
            if not (dt >= 1800 or (d > .05 and dt >= 300) or (d > .3 and dt >= 60) or (d > .1 and turn > 15 and dt >= 30)):
                return
        v.pt = (now, v.lat, v.lon, v.cog)
        if v.buf is None: v.buf = bytearray()
        v.buf += pack(now, v.lat, v.lon, v.sog, v.cog)

    # ---------------------------------------------------------------- persistence
    def _drain(self):
        cols = Vessel.PERSIST
        rows, chunks = [], {}
        for v in self.v.values():
            if v.dirty:
                rows.append(tuple(getattr(v, c) for c in cols)); v.dirty = False
            if v.buf:
                for p in POINT.iter_unpack(v.buf): chunks.setdefault((p[0] // BUCKET, v.mmsi), bytearray()).extend(POINT.pack(*p))
                v.buf = None
        rows.sort()
        return rows, [(b, m, bytes(d)) for (b, m), d in sorted(chunks.items())]

    def _store(self, rows, chunks):
        cols = Vessel.PERSIST
        db.write(f"INSERT OR REPLACE INTO vessels({','.join(cols)}) VALUES({','.join('?' * len(cols))})", rows, many=True)
        db.write("INSERT INTO tracks VALUES(?,?,?) ON CONFLICT(bucket,mmsi) DO UPDATE SET data=CAST(data||excluded.data AS BLOB)", chunks, many=True)

    async def save(self):
        rows, chunks = self._drain()
        try: await asyncio.to_thread(self._store, rows, chunks)
        except Exception:                          # disk full or locked: put it back and try again next time
            for b, m, d in reversed(chunks):
                if v := self.v.get(m): v.buf = bytearray(d) + (v.buf or b"")
            for r in rows:
                if v := self.v.get(r[0]): v.dirty = True
            raise
        return len(rows), len(chunks)

    def save_now(self):
        self._store(*self._drain())

    def evict(self):
        cut = time.time() - 48 * 3600
        for m in [m for m, v in self.v.items() if v.ts < cut and v.static_ts < cut and not v.dirty and not v.buf]:
            v = self.v.pop(m)
            if self.by_imo.get(v.imo) == m: del self.by_imo[v.imo]
        if len(self.by_imo) > 2 * len(self.v): self.by_imo = {v.imo: m for m, v in self.v.items() if v.imo}        # numbers no longer sent

    async def purge(self):
        now = int(time.time())
        await db.awrite("DELETE FROM tracks WHERE bucket<?", ((now - settings.track_days * 86400) // BUCKET,))
        await db.awrite("DELETE FROM alerts WHERE status='closed' AND ts<?", (now - settings.alert_days * 86400,))
        await db.awrite("DELETE FROM notes WHERE alert_id IS NOT NULL AND alert_id NOT IN (SELECT id FROM alerts)")
        await db.awrite("DELETE FROM identity WHERE ts<?", (now - 365 * 86400,))
        await db.awrite("DELETE FROM vessels WHERE ts<?", (now - 180 * 86400,))
        await db.awrite("DELETE FROM sessions WHERE expires<?", (now,))
        await db.awrite("DELETE FROM access WHERE ts<?", (now - 180 * 86400,))
        await db.awrite("DELETE FROM stats WHERE ts<?", (now - 90 * 86400,))
        await db.awrite("PRAGMA incremental_vacuum(2000)")

    # ---------------------------------------------------------------- queries
    def live(self, now=None):
        """Ships heard recently. A list from one atomic copy, so threads can walk it while messages arrive."""
        cut = (now or time.time()) - settings.live_hours * 3600
        return [v for v in list(self.v.values()) if v.lat is not None and v.ts > cut]

    def snapshot(self, box, since=0):
        now = int(time.time())
        out = bytearray(struct.pack("<II", now, 0))
        n = 0
        for v in self.live(now):
            if max(v.ts, v.rx) < since or not in_box(v.lat, v.lon, box): continue
            h = v.hdg if v.hdg is not None else v.cog
            out += LIVE.pack(v.mmsi, round(v.lat * 1e5), round(v.lon * 1e5), 65535 if v.sog is None else round(v.sog * 10),
                             65535 if h is None else round(h), v.type, v.risk, min(65535, (now - v.ts) // 60))
            n += 1
        out[4:8] = struct.pack("<I", n)
        return bytes(out)

    def track(self, mmsi, t0, t1):
        t0 = max(t0, time.time() - (settings.track_days + 1) * 86400)            # nothing older is kept, so do not look for it
        rows = db.read("SELECT data FROM tracks WHERE mmsi=? AND bucket IN (WITH RECURSIVE b(x) AS (VALUES(?) UNION ALL SELECT x+1 FROM b WHERE x<?) SELECT x FROM b) ORDER BY bucket",
                       (mmsi, int(t0) // BUCKET, int(t1) // BUCKET))
        v = self.v.get(mmsi)
        blob = b"".join(r["data"] for r in rows) + bytes(v.buf if v and v.buf else b"")
        return [p for p in unpack(blob) if t0 <= p[0] <= t1]

    def full_track(self, mmsi, t0, t1):
        """Our own positions, extended with the network's archive where we have none."""
        own = self.track(mmsi, t0, t1)
        if not settings.lookups or own and own[0][0] < t0 + 3600 and own[-1][0] > t1 - 7200: return own
        try: far = openwaters.track(mmsi, t0, t1)
        except Exception as e:
            log.info("track lookup failed: %s", e)
            far = []
        have = sorted(p[0] for p in own)
        near = lambda t: (i := bisect(have, t)) and t - have[i - 1] < 300 or i < len(have) and have[i] - t < 300
        return sorted(own + [p for p in far if not near(p[0])])

    def regions(self):
        """Traffic of the last hour in every named area."""
        now, out = time.time(), {k: {"total": 0, "cargo": 0, "tanker": 0, "listed": 0, "slow": 0, "box": b} for k, b in AREAS.items()}
        for v in self.live(now):
            if now - v.ts >= 3600: continue
            for k in area_cells().get((int(v.lat // 1), int(v.lon // 1)), ()):
                if not in_box(v.lat, v.lon, AREAS[k]): continue
                r = out[k]
                r["total"] += 1; r["cargo"] += v.type == 1; r["tanker"] += v.type == 2; r["listed"] += v.risk >= 50; r["slow"] += (v.sog or 0) < 1
        return out

    async def record_stats(self):
        hour, now = int(time.time()) // 3600 * 3600, time.time()
        c = {k: r["total"] for k, r in (await asyncio.to_thread(self.regions)).items()}
        near = [v for v in self.live(now) if now - v.ts < 3600]
        c["world"], c["high_risk"] = len(near), sum(v.risk >= 50 for v in near)
        await db.awrite("INSERT INTO stats VALUES(?,?,?) ON CONFLICT(key,ts) DO UPDATE SET n=max(n,excluded.n)",
                        [(hour, k, n) for k, n in c.items()], many=True)


@lru_cache(1)
def area_cells():
    """One-degree cell -> named areas touching it, so that a ship is compared with one or two boxes instead of all."""
    out = {}
    for k, (s, w, n, e) in AREAS.items():
        for la in range(int(s // 1), int(n // 1) + 1):
            for lo in range(int(w // 1), int(e // 1) + 1): out.setdefault((la, lo), []).append(k)
    return out


fleet = Fleet()
