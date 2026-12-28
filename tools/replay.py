"""Replay a database's stored tracks through the detectors in time order, to measure a rule change before shipping it.

    python tools/replay.py DB [--root OTHER_CHECKOUT] [--out alerts.json]

Stored tracks are thinned and carry no navigation status, so three things are modelled: area feeds deliver in 15-minute
sweeps, ships at rest are heard more often than they are stored, and "at anchor" is assumed for a stopped ship whose
latest record says so. Nothing is written to DB; a temporary database is used."""

import argparse
import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import time
from collections import Counter, defaultdict
from pathlib import Path
from types import SimpleNamespace

import numpy as np

a = argparse.ArgumentParser()
a.add_argument("db"); a.add_argument("--root", default=str(Path(__file__).parent.parent)); a.add_argument("--out")
args = a.parse_args()
os.environ |= {"DB_PATH": tempfile.mkdtemp() + "/replay.db", "LIVE_FEEDS": "false", "LOOKUPS": "false"}
sys.path.insert(0, args.root)

import fleet as fleet_mod
from database import db
from detection import engine as engine_mod, risk as risk_mod
from ontology.geo import nearest_cable
from ontology.models import SOURCE_BOXES, valid_imo

clock = SimpleNamespace(now=0.0, time=lambda: clock.now, strftime=time.strftime, gmtime=time.gmtime, monotonic=time.monotonic)
for m in (fleet_mod, engine_mod, risk_mod): m.time = clock
if (b := sys.modules.get("detection.baseline")): b.time = clock

src = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True); src.row_factory = sqlite3.Row
ships = {r["mmsi"]: dict(r) for r in src.execute("SELECT * FROM vessels")}
FEEDS = list(SOURCE_BOXES)


def load():
    """All points as one array sorted by arrival, with the rows the store left out put back."""
    raw = np.dtype([("ts", "<u4"), ("la", "<i4"), ("lo", "<i4"), ("s", "<u2"), ("c", "<u2")])
    parts, ids = [], []
    for m, d in src.execute("SELECT mmsi,data FROM tracks"): parts.append(np.frombuffer(d, raw)); ids.append(np.full(len(parts[-1]), m))
    p = np.concatenate(parts)
    x = np.column_stack([np.concatenate(ids), p["ts"], p["la"] / 1e5, p["lo"] / 1e5, np.where(p["s"] == 65535, np.nan, p["s"] / 10), np.where(p["c"] == 65535, np.nan, p["c"] / 10)])
    x = x[np.lexsort((x[:, 1], x[:, 0]))]
    same, dt = x[1:, 0] == x[:-1, 0], x[1:, 1] - x[:-1, 1]
    d = 60 * np.hypot(x[1:, 2] - x[:-1, 2], (x[1:, 3] - x[:-1, 3]) * np.cos(np.radians(x[1:, 2])))
    rest = np.flatnonzero(same & (dt > 1000) & (dt <= 1900) & (d < .06))                 # at rest: heard in every sweep, stored every half hour
    fill = x[rest].copy(); fill[:, 1] += dt[rest] // 2
    leap = np.flatnonzero(same & (d > 10) & (d / np.maximum(dt, 20) * 3600 > 70)) + 1    # an accepted displacement was confirmed by a second fix
    twin = x[leap].copy(); twin[:, 1] -= 1
    x = np.concatenate([x, fill, twin])
    feed = np.full(len(x), len(FEEDS))
    for i, n in enumerate(FEEDS):
        for s, w, no, e in SOURCE_BOXES[n]: feed[(x[:, 2] >= s) & (x[:, 2] <= no) & (x[:, 3] >= w) & (x[:, 3] <= e)] = i
    feed[feed == len(FEEDS)] = FEEDS.index("Finland")        # false positions from the Baltic fall outside every box
    due = np.where(feed == FEEDS.index("Finland"), x[:, 1] // 60 * 60 + 60, x[:, 1] // 900 * 900 + 900)
    o = np.lexsort((x[:, 1], due))
    return x[o], feed[o], due[o]


async def store_old(e):
    """What the first version's writer did, without its network lookups."""
    while not e.queue.empty():
        q = e.queue.get_nowait()
        if q[1] == "cable" and nearest_cable(q[6], q[7])[1] > 4: e._forget(q[3], "cable"); continue
        i = db.write("INSERT INTO alerts(ts,type,severity,mmsi,mmsi2,name,lat,lon,title,details,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?)", (*q[:9], json.dumps(q[9]), q[0]))
        if q[1] == "dark": e.gaps[q[3]] = i


async def main():
    x, feed, due = load()
    t0 = time.time()
    f, clock.now = fleet_mod.fleet, due[0]
    db.write("INSERT INTO listings VALUES(?,?,?,?,?,?,?,?,?)", [tuple(r) for r in src.execute("SELECT * FROM listings")], many=True)
    e = f.engine = engine_mod.Engine(f)
    f.load(); e.load()
    say = {n: f.feed(n)[0] for n in FEEDS}
    for s in f.sources.values(): s.update(up=True, since=int(due[0]) - 3600, last=int(due[0]))
    changes = defaultdict(list)
    for r in src.execute("SELECT mmsi,ts,field,old,new FROM identity ORDER BY ts"): changes[r["ts"] // 60 * 60 + 60].append(r)
    hist = defaultdict(list)
    f.track = lambda m, a, b: [p for p in hist[m] if a <= p[0] <= b]

    def static(m, ts, **k):
        r = ships.get(m) or {}
        get = lambda c, d: k.get(c) or r.get(c) or d
        return {"kind": "static", "mmsi": m, "ts": ts, "name": get("name", ""), "klass": r.get("klass") or "A", "imo": int(get("imo", 0)), "callsign": get("callsign", ""),
                "type": get("type", 0), "length": get("length", 0), "beam": get("beam", 0), "draught": get("draught", 0), "dest": get("dest", ""), "eta": ""}
    known, i, n, t = set(), 0, len(x), int(due[0])
    rows = x.tolist()
    while i < n:
        clock.now = t
        for r in changes.pop(t, ()): f.on_message(static(r["mmsi"], r["ts"], **{r["field"]: r["new"]}), "Finland")
        while i < n and due[i] <= t:
            m, ts, la, lo, s, c = rows[i]; m, ts, name = int(m), int(ts), FEEDS[feed[i]]
            i += 1
            s, c = None if s != s else s, None if c != c else c
            if m not in known: known.add(m); say[name](static(m, ts))
            r = ships.get(m) or {}
            nav = r.get("nav") if s is not None and s < 1 and r.get("nav") in (1, 5, 6) or r.get("nav") in (3, 7) else 0
            say[name]({"kind": "pos", "mmsi": m, "ts": ts, "name": "", "klass": r.get("klass") or "A", "lat": la, "lon": lo, "sog": s, "cog": c, "hdg": None, "nav": nav})
            hist[m].append((ts, la, lo, s, c))
        for s in f.sources.values(): s["last"] = t
        if t % 300 == 0:
            for v in f.v.values(): v.buf = None
            e.sweep_gaps(t); e.sweep_pairs(t)
            await (e.tick(t) if hasattr(e, "tick") else asyncio.sleep(0))
        await (e.flush() if hasattr(e, "flush") else store_old(e))
        await asyncio.sleep(0)
        t += 60
    await asyncio.sleep(1)
    days = (due[-1] - due[0]) / 86400
    A = db.read("SELECT * FROM alerts ORDER BY id")
    print(f"{n} positions, {len(f.v)} ships, {days:.1f} days, replayed in {time.time() - t0:.0f} s")
    for (k, sev), c in sorted(Counter((r["type"], r["severity"]) for r in A).items()): print(f"  {k:10} severity {sev}: {c:5}  ({c / days:.1f} a day)")
    print("  status:", dict(Counter((r["type"], r["status"], r["disposition"]) for r in A)))
    live = [v for v in f.v.values() if v.ts > t - 86400]
    for name, vs in (("listed", [v for v in live if v.listing]), ("not listed", [v for v in live if not v.listing])):
        print(f"  risk, {name}:", {f"{a}-{b - 1}": sum(a <= v.risk < b for v in vs) for a, b in ((0, 10), (10, 20), (20, 35), (35, 50), (50, 70), (70, 101))})
    if args.out: Path(args.out).write_text(json.dumps(A))
    return f


if __name__ == "__main__": asyncio.run(main())
