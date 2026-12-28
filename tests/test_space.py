"""Satellite checks on synthetic pictures: no network. Run: python -m pytest tests"""

import asyncio
import os
import tempfile
import time

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import numpy as np
import pytest
from database import db
from detection import space
from fleet import BUCKET, fleet, pack
from ingestion import imagery
from ontology import sensors
from ontology.models import AREAS, Vessel

T = int(time.time()) // 900 * 900 - 20 * 3600
SEA = (36.05, 14.95)            # off Malta: open water inside an analysed area
AREA = "Hurd Bank, Malta"


def scene(ts=T, name="S1D_IW_GRDH_1SDV_TEST", sensor="radar", ascending=False):
    return {"id": name, "sensor": sensor, "collection": sensors.RADAR if sensor == "radar" else sensors.OPTICAL, "ts": ts, "platform": "Sentinel-1", "cloud": None, "mode": "IW", "ascending": ascending, "bands": ["vv", "vh"],
            "ring": [[16.4, 35.0], [16.7, 36.5], [13.9, 36.9], [13.6, 35.4], [16.4, 35.0]]}


def sea(h, w, level=45.0, seed=1):
    """Speckled water in two polarisations, like a four-look radar amplitude."""
    g = np.random.default_rng(seed)
    return np.stack([np.sqrt(g.gamma(16, 1 / 16, (h, w))) * k for k in (level, level / 2.6)]).astype(np.float32)


def paint(a, box, lat, lon, length, bearing=0.0, bright=2500.0, width=30, px=20.0):
    h, w = a.shape[1:]
    s, west, n, e = box
    y, x = np.mgrid[:h, :w]
    north = ((n - (y + .5) / h * (n - s)) - lat) * 111320
    east = ((west + (x + .5) / w * (e - west)) - lon) * 111320 * np.cos(np.radians(lat))
    b = np.radians(bearing)
    al, ac = north * np.cos(b) + east * np.sin(b), east * np.cos(b) - north * np.sin(b)
    hull = (abs(al) <= length / 2) & (abs(ac) <= max(width, px) / 2)
    a[0][hull], a[1][hull] = bright, bright / 5


class World:
    """Stands in for the picture service: paints the same ships into any crop asked for."""
    def __init__(self, ships, level=45.0, empty_before=T - 3600):
        self.ships, self.level, self.empty_before, self.calls = ships, level, empty_before, 0

    def crop(self, sc, box, w, h):
        self.calls += 1
        a = sea(h, w, self.level, seed=self.calls)
        for lat, lon, length, *fixed in self.ships:
            if sc["ts"] > self.empty_before or fixed: paint(a, box, lat, lon, length)
        return a

    def search(self, t0, t1, **k): return [scene(T - d * 86400, f"S1D_IW_GRDH_1SDV_OLD{d}") for d in (12, 24)]


def track(mmsi, lat, lon, length=200, sog=0.0, cog=90.0, name=None, t=T):
    v = fleet.v[mmsi] = Vessel(mmsi)
    v.name, v.length, v.type, v.ts, v.lat, v.lon = name or f"SHIP {mmsi}", length, 2, t, lat, lon
    for dt in (-1500, -600, 300, 1200):
        la, lo = sensors.offset(lat, lon, cog, sog * 1852 / 3600 * dt)
        db.write("INSERT INTO tracks VALUES(?,?,?) ON CONFLICT(bucket,mmsi) DO UPDATE SET data=CAST(data||excluded.data AS BLOB)", ((t + dt) // BUCKET, mmsi, pack(t + dt, la, lo, sog, cog)))
    db.write("INSERT OR REPLACE INTO vessels(mmsi,name,length,ts) VALUES(?,?,?,?)", (mmsi, v.name, length, t))


@pytest.fixture(autouse=True)
def clean():
    for t in ("tracks", "vessels", "space_checks", "space_objects", "space_scenes", "space_fixed"): db.write(f"DELETE FROM {t}")
    fleet.v.clear(); space._passes.clear()


@pytest.fixture
def world(monkeypatch):
    def use(ships, **k):
        w = World(ships, **k)
        monkeypatch.setattr(imagery, "crop", w.crop); monkeypatch.setattr(imagery, "search", w.search)
        return w
    return use


def test_position_between_reports():
    fix = lambda t, lon, sog=12.0, cog=90.0: (t, 0.0, lon, sog, cog)
    p = space.interpolate([fix(0, 0.0), fix(900, .05)], 450)
    assert abs(p["lon"] - .025) < 1e-6 and p["err"] < 150 and abs(p["sog"] - 12) < .1 and abs(p["cog"] - 90) < 1
    turned = space.interpolate([fix(0, 0.0, cog=0), fix(900, .05, cog=180)], 450)
    assert turned["err"] > 3 * p["err"]                                             # reports that disagree make the position less certain
    one = space.interpolate([fix(0, 0.0)], 1800)
    assert one["after"] is None and one["err"] > 3000 and one["lon"] > .09
    assert space.interpolate([fix(0, 0.0)], 9000) is None and space.interpolate([], 5) is None
    assert space.interpolate([fix(0, 0.0), fix(900, 5.0)], 450) is None               # 1,200 knots is not one ship
    still = space.interpolate([fix(0, 0.0, 0, None), fix(30000, .0001, 0, None)], 15000)
    assert still and still["err"] < 400
    east = space.interpolate([(0, 0, 179.99, 10, 90), (900, 0, -179.99, 10, 90)], 450)
    assert abs(abs(east["lon"]) - 180) < 1e-6


def test_radar_geometry():
    s = scene()
    assert abs(sensors.heading(s) - 189) < 4                                        # southbound, a little west of south
    assert 344e3 < sensors.ground_range(s, *SEA) < 600e3
    b, m = sensors.shift(s, *SEA, 12, 280)                                          # sailing away from the radar, which looks west here
    toward = sensors.shift(s, *SEA, 12, 100)
    assert 300 < m < 560 and abs((b - toward[0]) % 360 - 180) < 1 and abs((toward[0] - sensors.heading(s)) % 360) < 1
    assert sensors.shift(s, *SEA, 12, sensors.heading(s))[1] < 5 and sensors.shift(s, *SEA, 0, 90) == (0.0, 0.0)


def test_detector_finds_ships_and_nothing_else():
    box = space.around(*SEA, 7000)
    a = sea(700, 700)
    ok = np.ones((700, 700), bool)
    assert space.objects(a, box, 20, ok) == []
    want = [(36.06, 14.93, 330), (36.02, 14.97, 200), (36.08, 14.99, 120)]
    for lat, lon, l in want: paint(a, box, lat, lon, l, bearing=30)
    got = space.objects(a, box, 20, ok)
    assert len(got) == 3
    for lat, lon, l in want:
        o = min(got, key=lambda o: sensors.metres(lat, lon, o["lat"], o["lon"]))
        assert sensors.metres(lat, lon, o["lat"], o["lon"]) < 40 and abs(o["length"] - l) < space.LENGTH_90 + 20
    ok[:, :350] = False
    assert all(o["lon"] > SEA[1] for o in space.objects(a, box, 20, ok))
    a[0][::3, ::3] = 3000
    with pytest.raises(space.Cluttered): space.objects(a, box, 20, np.ones((700, 700), bool))


def test_artefacts_are_dropped():
    s, h = scene(), sensors.heading(scene())
    main = {"lat": SEA[0], "lon": SEA[1], "peak": 3500, "length": 250}
    at = lambda bearing, m, peak: dict(zip(("lat", "lon"), sensors.offset(*SEA, bearing, m)), peak=peak, length=40)
    ghost, arm, ship, faint = at(h, 5000, 150), at(h + 90, 900, 300), at(h + 45, 900, 300), at(h, 5000, 2000)
    out = space.tidy(s, [ghost, main, arm, ship, faint])
    assert main in out and ship in out and faint in out and ghost not in out and arm not in out


def test_check_confirms_with_doppler_shift(world):
    track(1, *SEA, 220, sog=12, cog=280)
    b, m = sensors.shift(scene(), *SEA, 12, 280)
    world([(*sensors.offset(*SEA, b, m), 220)])
    v = space.check(1, scene())
    assert v["result"] == "confirmed" and v["distance_m"] < 100 and abs(v["length_m"] - 220) < 80 and "displaced" in v["note"]
    e = space.evidence(1, 14)
    assert e[0]["result"] == "confirmed" and e[0]["sensor"] == "radar" and e[0]["extra"]["shift_m"] > 300


def test_absent_is_conservative(world):
    track(1, *SEA, 250)
    world([])
    assert space.check(1, scene())["result"] == "absent"
    world([(*sensors.offset(*SEA, 90, 2500), 250)])
    assert space.check(1, scene())["result"] == "unclear"                            # a similar stranger nearby may be the ship
    world([], level=170.0)
    assert "rough" in space.check(1, scene())["note"]
    world([(*SEA, 60)])                                                              # something small where the ship should be
    assert space.check(1, scene())["result"] != "absent"
    for length in (60, 0):
        track(2, *SEA, length)
        world([])
        assert space.check(2, scene())["result"] == "unclear"
    track(3, 35.95, 14.40, 250)                                                      # beside the Maltese coast
    assert space.check(3, scene())["result"] != "absent"
    assert "did not hear" in space.check(99, scene())["note"]


def test_wrong_size_and_neighbours(world):
    track(1, *SEA, 330)
    world([(*SEA, 80)])
    assert space.check(1, scene())["result"] == "unclear"
    track(2, *sensors.offset(*SEA, 90, 60), 300, name="BARGE")
    world([(*SEA, 330)])
    assert {space.check(m, scene())["result"] for m in (1, 2)} == {"confirmed"}      # side by side they are one shape
    track(3, *sensors.offset(*SEA, 0, 320), 80, name="SMALL")
    world([(*sensors.offset(*SEA, 0, 320), 80)])
    assert space.check(1, scene())["result"] != "confirmed"


def test_optical_offset_cloud_and_photo(monkeypatch):
    track(1, *SEA, 250)
    s = scene(sensor="optical") | {"id": "S2A_TEST", "meta": None}

    def crop(ship=True, cloud=0):
        def f(sc, box, w, h):
            a = np.full((3, h, w), 1100, np.float32) + np.random.default_rng(1).normal(0, 12, (3, h, w))
            if ship: paint(a, box, *SEA, 250, bright=3000, px=10)
            a[1][a[0] > 2500] = 2500
            a[2] = 6
            a[2][:, :int(w * cloud)] = 9
            return a.astype(np.uint16)
        return f
    monkeypatch.setattr(imagery, "crop", crop())
    assert space.check(1, dict(s))["result"] == "confirmed"
    monkeypatch.setattr(imagery, "crop", crop(ship=False, cloud=.8))
    assert space.check(1, dict(s))["result"] == "cloud"
    monkeypatch.setattr(imagery, "crop", crop(ship=False))
    assert space.check(1, dict(s))["result"] == "absent"


class Engine:
    def __init__(self): self.events, self.alerts = [], []
    def raise_event(self, *a, **k): self.events.append((a, k))
    def raise_alert(self, *a, **k): self.alerts.append((a, k))


def fleet_at_sea(n=8):
    """Ships 3 km apart around the test point, all heard."""
    out = []
    for i in range(n):
        p = sensors.offset(*SEA, i * 360 / n, 5000)
        track(100 + i, *p, 200)
        out.append((*p, 200))
    return out


def scan(monkeypatch, tiles=4):
    fleet.engine = e = Engine()
    monkeypatch.setattr(space, "TILES_SCENE", tiles)
    s = scene()
    found = asyncio.run(space.scan(space.start(s, AREA), s, 0))
    return e, found


def test_radar_watch_finds_the_silent_ship(world, monkeypatch):
    world(fleet_at_sea() + [(*SEA, 230)])
    e, found = scan(monkeypatch)
    assert found["stats"]["matched"] == 8 and found["stats"]["large_found"] == 8 and found["stats"]["unseen"] == 1
    (kind, sev, title, lat, lon, details), _ = e.events[0]
    assert len(e.events) == 1 and kind == "unseen" and "no AIS we received" in title and sensors.metres(lat, lon, *SEA) < 60 and "naval" in details["note"]
    assert space.evidence(100)[0]["auto"] and space.evidence(100)[0]["result"] == "confirmed"
    assert not db.read("SELECT 1 FROM space_objects WHERE kind='raw'") and db.read("SELECT status FROM space_scenes")[0]["status"] == "done"


def test_structures_and_deaf_areas_raise_nothing(world, monkeypatch):
    world(fleet_at_sea() + [(*SEA, 230, "fixed")])
    e, found = scan(monkeypatch)
    assert not e.events and found["stats"]["fixed"] == 1 and len(db.read("SELECT * FROM space_fixed")) == 1
    for t in ("tracks", "space_objects", "space_scenes", "space_fixed"): db.write(f"DELETE FROM {t}")
    fleet.v.clear()
    world([(*sensors.offset(*SEA, i * 45, 5000), 200) for i in range(8)])            # radar is busy, AIS is silent: our receivers, not a dark fleet
    e, found = scan(monkeypatch, 60)
    assert not e.events and not e.alerts and found["stats"]["nocover"] == 8, found["stats"]


def test_ship_missing_from_the_picture_is_flagged_once(world, monkeypatch):
    ships = fleet_at_sea()
    world(ships[1:])
    e, found = scan(monkeypatch)
    assert [a[0][1].mmsi for a in e.alerts] == [100] and e.alerts[0][0][0] == "absent"
    world([])                                                                         # everybody missing means disturbed positions or a bad picture
    for t in ("space_objects", "space_scenes", "space_checks"): db.write(f"DELETE FROM {t}")
    e, found = scan(monkeypatch)
    assert not e.alerts


def test_interrupted_scan_resumes(world, monkeypatch):
    w = world(fleet_at_sea())
    good, n = w.crop, [0]

    def flaky(*a):
        n[0] += 1
        if n[0] == 3: raise imagery.Unavailable("down")
        return good(*a)
    monkeypatch.setattr(imagery, "crop", flaky)
    with pytest.raises(imagery.Unavailable): scan(monkeypatch)
    row, s = space.next_scene()
    assert row["done"] == 2 and row["tries"] == 1 and s["id"] == scene()["id"]
    fleet.engine = Engine()
    assert asyncio.run(space.scan(row, s, 0))["stats"]["matched"] == 8


def test_malformed_catalogue_records_are_skipped(monkeypatch):
    good = {"id": "S1D_X", "collection": sensors.RADAR, "geometry": {"type": "Polygon", "coordinates": [scene()["ring"]]}, "properties": {"datetime": "2026-12-27T06:06:00Z", "sar:instrument_mode": "IW", "sar:polarizations": ["VV", "VH"], "sat:orbit_state": "descending"}}
    reply = type("R", (), {"json": lambda self: {"features": [good, {"id": "bad"}, good | {"geometry": None}]}})()
    monkeypatch.setattr(imagery, "_call", lambda *a, **k: reply)
    assert [s["id"] for s in imagery.search(0, 1, box=AREAS[AREA])] == ["S1D_X"]


def test_api_shapes():
    from api import space as api
    assert api.jobs() == []
    track(1, *SEA)
    r = api.ship_passes(1)
    assert r["passes"] == [] and "switched off" in r["error"] and r["checks"] == []
    db.write("INSERT INTO space_objects(scene,area,ts,lat,lon,length,kind,mmsi) VALUES('S','X',?,1,2,200,'matched',1),('S','X',?,1,2,200,'small',NULL)", (T, T))
    d = api.detections()
    assert len(d["items"]) == 1 and d["items"][0]["name"] == "SHIP 1"


def test_archive_is_only_for_checks_people_start(world, monkeypatch):
    from config import settings
    from ingestion import openwaters
    asked = []
    def archive(*a):
        asked.append(a)
        raise openwaters.Busy("limit")
    monkeypatch.setattr(settings, "lookups", True)
    monkeypatch.setattr(openwaters, "track", archive)
    world(fleet_at_sea()[1:])
    e, found = scan(monkeypatch)                     # includes follow-up checks of ships that were not found
    assert e.alerts and space.passes(100)["remark"] == "" and not asked
    assert "request limit" in space.passes(100, archive=True)["remark"] and len(asked) == 1


def test_a_picture_that_lies_about_its_size_is_refused():
    import io
    import numpy as np
    from ingestion import imagery
    good = io.BytesIO(); np.save(good, np.ones((2, 8, 9), np.uint8)); good = good.getvalue()
    assert imagery._array(good, 8, 9).sum() == 144
    huge = io.BytesIO(); np.lib.format.write_array_header_1_0(huge, {"descr": "<f8", "fortran_order": False, "shape": (2, 900000, 900000)})
    for bad in (huge.getvalue(), good[:-5], b"", b"<html>", good.replace(b"NUMPY\x01", b"NUMPY\x09")):
        with pytest.raises(imagery.Unavailable): imagery._array(bad, 8, 9)
