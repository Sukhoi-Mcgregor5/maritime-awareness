"""Detection, parsing and storage tests on synthetic traffic. Run: python -m pytest tests"""

import asyncio
import os
import tempfile
import time

os.environ["DB_PATH"] = tempfile.mkdtemp() + "/t.db"
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import pytest
from database import db
from detection.engine import Engine
from fleet import Fleet, unpack
from ingestion.ais import parse
from ingestion.reference import parse_listings
from ontology.geo import in_polygon, nearest_cable, nm, on_cable, shore_nm
from ontology.models import flag_of, valid_imo, vessel_type

T0 = int(time.time()) - 12 * 3600
MID = (45.0, -35.0)      # mid-Atlantic, 250+ NM offshore


@pytest.fixture
def f():
    for t in ("alerts", "vessels", "tracks", "identity", "listings", "zones", "watch", "baseline"): db.write(f"DELETE FROM {t}")
    db.set("lost_spots", []); x = Fleet(); x.engine = Engine(x); x.engine.load(); x.feed("test"); x.sources["test"].update(up=True, since=T0 - 7200)
    return x


def pos(m, t, lat, lon, sog=10.0, cog=90.0, nav=0, name="X"):
    return {"kind": "pos", "mmsi": m, "ts": t, "name": name, "klass": "A", "lat": lat, "lon": lon, "sog": sog, "cog": cog, "hdg": None, "nav": nav}


def static(m, t, imo=0, type=2, name="X", length=200):
    return {"kind": "static", "mmsi": m, "ts": t, "name": name, "klass": "A", "imo": imo, "callsign": "", "type": type, "length": length, "beam": 30, "draught": 9, "dest": "", "eta": ""}


def raised(f): 
    out = []
    while not f.engine.queue.empty(): out.append(f.engine.queue.get_nowait())
    return out


def run(fn):
    async def go():
        r = fn(); await asyncio.sleep(.05); return r
    return asyncio.run(go())


def test_reference():
    assert flag_of(250000001) == "IE" and flag_of(636012345) == "LR" and flag_of(970123456) == ""
    assert valid_imo(9074729) and not valid_imo(9074728) and not valid_imo(0)
    assert vessel_type(80) == 2 and vessel_type(30) == 4 and vessel_type(None) == 0
    assert shore_nm(*MID) == 250 and shore_nm(53.35, -6.4) == 0 and 10 < shore_nm(53.5, -5.2) < 30
    assert abs(nm(0, 0, 0, 1) - 60) < .1
    assert in_polygon(1, 1, [[0, 0], [2, 0], [2, 2], [0, 2]]) and not in_polygon(3, 1, [[0, 0], [2, 0], [2, 2], [0, 2]])


def test_parse():
    m = {"MessageType": "PositionReport", "MetaData": {"MMSI": 250000001, "ShipName": "TEST  @@"}, "Message": {"PositionReport": {
        "Latitude": 53.1, "Longitude": -5.9, "Sog": 102.3, "Cog": 360, "TrueHeading": 511, "NavigationalStatus": 0}}}
    r = parse(m)
    assert r["name"] == "TEST" and r["sog"] is r["cog"] is r["hdg"] is None
    m["MetaData"]["MMSI"] = 2570000; assert parse(m) is None            # base station
    assert parse({"MessageType": "SubscriptionConfirmation", "Message": {}}) is None


def test_type_survives_positions(f):
    run(lambda: (f.on_message(static(250000001, T0)), f.on_message(pos(250000001, T0 + 9, *MID))))
    assert f.v[250000001].type == 2       # the old version reset this on every position


def test_track_roundtrip(f):
    def go():
        for i in range(60): f.on_message(pos(250000001, T0 + i * 60, 45 + i * .003, -35 + i * .002))
        f.save_now()
        for i in range(60, 70): f.on_message(pos(250000001, T0 + i * 60, 45 + i * .003, -35 + i * .002))
    run(go)
    p = f.track(250000001, T0, T0 + 5000)
    assert 8 < len(p) < 70 and p == sorted(p) and abs(p[0][1] - 45) < 1e-4
    f.save_now(); assert f.track(250000001, T0, T0 + 5000) == p


def test_sanctions_match(f):
    csvt = "type,caption,imo,risk,countries,flag,mmsi,id,url,datasets,aliases\nVESSEL,BAD SHIP,IMO9074729,sanction,,,636000001,a,,x,\nVESSEL,OTHER,,mare.shadow,,,636000002,b,,x,\n"
    f.set_listings([dict(zip(("id", "name", "imo", "mmsi", "risk", "datasets", "flag", "url", "aliases"), r)) for r in parse_listings(csvt)])
    run(lambda: [f.on_message(static(636000009, T0, 9074729)), f.on_message(static(636000002, T0, name="SOMEONE ELSE")), f.on_message(static(636000003, T0))])
    assert f.v[636000009].risk >= 70
    assert f.match(f.v[636000002])["match"] == "mmsi" and f.v[636000002].risk < 50     # MMSI alone is not proof
    assert f.v[636000003].listing is None


def test_sts(f):
    def go():
        for m, d in ((636000001, 0), (538000001, .002), (538000002, .2)): f.on_message(static(m, T0, name=str(m)))
        for t in range(0, 150 * 60, 300):
            for m, d in ((636000001, 0), (538000001, .002), (538000002, .2)): f.on_message(pos(m, T0 + t, MID[0], MID[1] + d, sog=.3, nav=1))
            f.engine.sweep_pairs(T0 + t)
    run(go)
    a = [x for x in raised(f) if x[1] == "sts"]
    assert len(a) == 1 and {a[0][3], a[0][4]} == {636000001, 538000001}


M, HOUR, LAT = 636000001, 3600, 45.1


def silence(f, hours=4.0, others=6, late=0, kind=2, length=200, every=900, until=None):
    """A ship reports for three hours on course 90 at 10 kn, then falls silent for `hours`, while others sail along its path.
    `others` vanish with it when `until` is set. Returns the time of the last sweep."""
    f.on_message(static(M, T0, type=kind, length=length))
    end = T0 + 3 * HOUR
    f.sources["test"]["since"] = T0 - 7200
    for k in range(others): f.on_message(static(538000100 + k, T0, name="o"))
    stop = end + int(hours * HOUR)
    for t in range(T0, stop + 1, 300):
        if t <= end and (t - T0) % every == 0: f.on_message(pos(M, t, LAT, -35 + (t - T0) / HOUR * 10 / 60 / .706))
        if (t - T0) % 900 == 0 and (until is None or t <= end + until):
            for k in range(others * 10): f.on_message(pos(538000100 + k % others + 100 * (k // others), t, LAT, -35.0 + .25 * (k // others) + .01 * (k % others), name="o"))
        f.sources["test"]["last"] = t
        if (t - T0) % 900 == 0: f.engine.sweep_gaps(t)
    return stop


def dark(f): return [x for x in raised(f) if x[1] == "dark"]
def after(h): return -35 + (3 + h) * 10 / 60 / .706          # longitude after h more hours on course


def test_ordinary_silence_is_held_back_and_explained(f):
    run(lambda: silence(f)); assert not dark(f) and M in f.engine.gaps
    run(lambda: f.on_message(pos(M, T0 + 7 * HOUR, LAT, after(4))))                      # exactly where it should be: reception
    assert not dark(f) and M not in f.engine.gaps and not (f.v[M].events or {}).get("dark")


def test_time_unaccounted_for_is_reported(f):
    run(lambda: silence(f, 5)); assert not dark(f)
    run(lambda: f.on_message(pos(M, T0 + 8 * HOUR, LAT, after(.3))))
    a = dark(f); assert len(a) == 1 and a[0][2] == 2 and 4.4 < a[0][9]["unaccounted_hours"] < 4.9 and abs(a[0][7] - after(0)) < .01      # placed where it vanished
    run(lambda: f.on_message(static(M, T0 + 8 * HOUR + 60) | {"draught": 12}))
    assert f.v[M].grade["dark"] == 3


def test_ship_of_interest_is_reported_while_silent_and_settled_later(f):
    f.watch[M] = "mine"
    run(lambda: silence(f, 2)); a = dark(f); assert len(a) == 1 and a[0][2] == 1 and "others_heard" in a[0][9]
    asyncio.run(f.engine.store(a[0]))

    async def back():
        f.on_message(pos(M, T0 + 5 * HOUR, LAT, after(2))); await f.engine.flush()
    asyncio.run(back())
    r = db.read("SELECT * FROM alerts WHERE type='dark'")[0]
    assert (r["status"], r["disposition"], r["severity"]) == ("closed", "explained", 1) and r["ended"] and "fits normal sailing" in r["details"] and not f.v[M].events


def test_back_before_the_alert_was_written(f):
    f.watch[M] = ""
    run(lambda: silence(f, 2)); run(lambda: f.on_message(pos(M, T0 + 5 * HOUR, LAT, after(2))))
    asyncio.run(f.engine.flush()); assert not db.read("SELECT 1 FROM alerts")


def held(f, **k):
    """Whether the silence was judged to be more than reception."""
    run(lambda: silence(f, **k)); return f.engine.gaps.get(M, {}).get("firm", False)


def test_silence_without_coverage(f): assert not held(f, others=0)                        # silence alone may be a hole in coverage
def test_silence_when_others_vanish_too(f): assert not held(f, until=0)                  # a receiver went down
def test_silence_of_a_ship_rarely_heard(f): assert not held(f, every=2700)
def test_silence_of_small_craft(f): assert not held(f, length=30)


def back_after(f, hours, sailed, **k):
    """Severities of gap alerts when the ship returns after `hours`, having made `sailed` hours of progress."""
    run(lambda: silence(f, min(hours, 4), **k)); assert not dark(f)
    run(lambda: f.on_message(pos(M, T0 + int((3 + hours) * HOUR), LAT, after(sailed)))); return [(x[2], x[9]["outcome"]) for x in dark(f)]


def test_long_stay_in_uneven_reception_is_a_weak_lead(f):
    a = back_after(f, 8, .3, until=0); assert len(a) == 1 and a[0][0] == 1 and "uneven" in a[0][1]
def test_short_delay_in_uneven_reception_is_nothing(f): assert not back_after(f, 8, 4, until=0)


def test_slow_together_is_weather(f):
    f.engine.held = [(T0 + 8 * HOUR, 1, LAT, after(3)), (T0 + 8 * HOUR, 2, LAT, after(3))]
    assert not back_after(f, 8, 4)                                                       # four hours late, like two others there that day
    f.engine.gaps.clear()


def test_sanctioned_ship_waiting_where_it_vanished(f):
    def met(sog):
        f.set_listings([{"id": "x", "imo": 9074729, "mmsi": None, "name": "BAD SHIP", "risk": "sanction", "datasets": "", "flag": "", "url": ""}])
        f.on_message(static(250000001, T0, 9074729)); f.on_message(pos(250000001, T0 + 7 * HOUR, LAT + .02, after(0), sog=sog))
    run(lambda: met(.5)); assert [x[0] for x in back_after(f, 8, .3)] == [3]


def test_gap_ignored_after_our_outage(f):
    feed = f.sources["test"]
    run(lambda: silence(f, 1)); feed["since"] = T0 + 3 * HOUR; f.engine.sweep_gaps(T0 + 5 * HOUR); assert M not in f.engine.gaps


def test_leaving_an_analysed_area_is_not_a_gap(f):
    from detection import engine
    engine.SOURCE_BOXES["test"] = [(44, -36, 46, -34.2)]
    try: assert not held(f)
    finally: del engine.SOURCE_BOXES["test"]


def test_same_hole_again_and_again(f):
    f.engine.spots = [(T0, 100 + i, LAT, after(0)) for i in range(4)]
    run(lambda: silence(f, 6.5)); assert not dark(f)                                     # still missing after six hours, but ships always vanish here


def test_still_missing_after_six_hours(f):
    run(lambda: silence(f, 6.5)); assert [x[2] for x in dark(f)] == [1]


def test_stream_areas_stay_inside_the_free_limit():
    from ontology.models import SOURCE_BOXES
    for k in ("Chokepoints", "Hotspots"): assert sum((n - s) * (e - w) for s, w, n, e in SOURCE_BOXES[k]) <= 100


def test_late_messages_do_not_move_a_ship_back(f):
    run(lambda: (f.on_message(pos(250000001, T0 + 600, 45, -35)), f.on_message(pos(250000001, T0, 44.9, -35))))
    assert f.v[250000001].lat == 45 and f.v[250000001].ts == T0 + 600


def test_digitraffic():
    from ingestion.digitraffic import static
    r = static({"mmsi": 255805693, "timestamp": 1798029502748, "name": "ADRIATA", "imo": 9005376, "eta": 834688, "shipType": 70, "draught": 64, "referencePointA": 89, "referencePointB": 15, "referencePointC": 9, "referencePointD": 7})
    assert r["length"] == 104 and r["draught"] == 6.4 and r["type"] == 1 and r["eta"].startswith("12-23")


def test_jump_needs_confirmation(f):
    def go():
        for i in range(10): f.on_message(pos(250000001, T0 + i * 60, 45, -35))
        f.on_message(pos(250000001, T0 + 700, 10, 10))                    # one bad fix is dropped
        f.on_message(pos(250000001, T0 + 760, 45, -35))
    run(go); assert not raised(f) and f.v[250000001].lat == 45
    run(lambda: [f.on_message(pos(250000001, T0 + 800 + i * 60, 10, 10)) for i in range(3)])
    assert [x[1] for x in raised(f)] == ["jump"] and f.v[250000001].lat == 10


def test_interference_is_one_alert(f):
    def go():
        for m in range(5):
            for i in range(8): f.on_message(pos(250000001 + m, T0 + i * 60, 45, -35 + m * .05))
            for i in range(2): f.on_message(pos(250000001 + m, T0 + 700 + m * 60 + i * 30, 48, -30))
    asyncio.run(_with(f, go))
    a = db.read("SELECT * FROM alerts ORDER BY id")
    assert [(x["mmsi"], x["status"], x["disposition"]) for x in a] == [(250000001, "closed", "explained"), (250000002, "closed", "explained"), (None, "open", None)]
    assert len(f.engine.jams) == 1 and len(f.engine.jams[0]["ships"]) == 5 and not f.v[250000001].events
    e = Engine(f); e.load(); assert e.jams[0]["ships"] >= {250000001, 250000002, 250000003}          # survives a restart


async def _with(f, fn):
    r = fn(); await f.engine.flush(); return r


def test_identity(f):
    m, day = 250000001, T0 - 86400
    run(lambda: [f.on_message(static(m, day + i * 600, n)) for i, n in enumerate((9074729, 9241061) * 30)])
    assert not raised(f) and len(db.read("SELECT 1 FROM identity")) == 2                   # two sets sharing an MMSI: logged once each way
    run(lambda: [f.on_message(static(m + 1, day + i * 1800, 9074729 if i < 3 else 9241061)) for i in range(20)])
    assert [(x[1], x[2]) for x in raised(f)] == [("identity", 3)]                          # a lasting change


def test_same_imo_twice(f):
    def two(apart):
        t = int(time.time()) - 60
        for m, d in ((250000001, 0), (250000002, apart)): f.on_message(pos(m, t, 45, -35 + d)); f.on_message(static(m, t + 1, 9074729))
    run(lambda: two(.01)); assert not raised(f)                                            # one ship with two sets
    f.v.clear(); run(lambda: two(3)); assert [x[1] for x in raised(f)] == ["identity"]


def loiter(f, hours, lat=45, lon=-34.1):
    f.on_message(static(250000001, T0 - 3 * 86400))
    for i in range(int(hours * 4)): f.on_message(pos(250000001, T0 - 3 * 86400 + i * 900, lat, lon, sog=.5))


def test_loiter_away_from_waiting_areas(f):
    run(lambda: loiter(f, 7)); assert [x[1] for x in raised(f)] == ["loiter"]


def test_no_loiter_where_ships_wait_or_near_a_port(f):
    for _ in range(6): f.engine.base.stopped(45, -34.1)
    run(lambda: loiter(f, 7)); assert not raised(f)
    f.v.clear(); run(lambda: loiter(f, 7, 52.4, 3.9)); assert "loiter" not in [x[1] for x in raised(f)]                # off IJmuiden, waiting for a berth


def test_zone(f):
    db.write("INSERT INTO zones(name,ring,on_enter,on_exit,types,listed_only,severity) VALUES('Z','[[-36,44],[-34,44],[-34,46],[-36,46]]',1,0,'',0,2)")
    f.engine.load_zones()
    run(lambda: (f.on_message(pos(250000001, T0 + 100, 45, -33.9)), f.on_message(pos(250000001, T0 + 1200, 45, -34.1))))
    assert [x[1] for x in raised(f)] == ["zone"]


def test_cable():
    lat, lon = 51.0, -20.0
    while not on_cable(lat, lon): lat -= .02
    assert nearest_cable(lat, lon)[1] < 6


def cable_case(monkeypatch, f, points, since, risk=0):
    """Judge a made-up track across a cable running north to south along 20 W."""
    from detection import engine
    hits = sum((a[2] + 20) * (b[2] + 20) < 0 for a, b in zip(points, points[1:]))
    monkeypatch.setattr(engine, "cables_near", lambda t: [("Test cable", .1, hits)])
    monkeypatch.setattr(f, "track", lambda *a: points)
    a = [T0, "cable", 1, 250000001, None, "X", 50, -20, "", {"since": since, "nav": 0, "risk": risk}]
    return a if f.engine.cable_facts(a) else None


def test_cable_behaviour(monkeypatch, f):
    line = lambda speeds: [(T0 - 6 * HOUR + i * 900, 50, -20.7 + sum(speeds[:i]) * .25 / 60 / .643, s, 90) for i, s in enumerate(speeds)]
    assert cable_case(monkeypatch, f, line([5] * 24), T0 - HOUR * 6) is None                                      # slow, but steadily so
    a = cable_case(monkeypatch, f, line([12] * 6 + [4.5] * 18), T0 - int(4.5 * HOUR)); assert a[2] == 1 and "Slowed from 12" in a[8]
    assert cable_case(monkeypatch, f, line([12] * 6 + [4.5] * 18), T0 - int(4.5 * HOUR), risk=80)[2] == 3          # a sanctioned ship doing the same
    back = [(T0 - 6 * HOUR + i * 900, 50 + i * .002, -20 + .05 * (1 if i // 3 % 2 else -1) * (1 + i % 3) / 2, 5, 90) for i in range(24)]
    assert "reversals" in cable_case(monkeypatch, f, back, T0 - 5 * HOUR)[8]
    still = [(T0 - 6 * HOUR + i * 900, 50, -20 + .001 * (i % 2), 0, 90) for i in range(24)]
    assert cable_case(monkeypatch, f, still, T0 - 5 * HOUR) is None                                               # at anchor without saying so


def test_track_shapes():
    from ontology.geo import bearing, cables_near, reversals, thin
    zig = [(i, 50, x, 5, 0) for i, x in enumerate((0, .1, .2, .1, 0, .1, .2))]
    assert reversals(zig) == 2 and reversals(zig[:3]) == 0 and abs(bearing((50, 0), (50, 1)) - 90) < 1
    assert len(thin([(i, 50, .0001 * (i % 2)) for i in range(50)])) == 2 and thin([]) == []
    lat, lon = 51.0, -20.0
    while nearest_cable(lat, lon)[1] > .5: lat -= .005
    c = cables_near([(0, lat - .3, lon, 5, 0), (1, lat + .3, lon, 5, 0)]); assert any(k % 2 for _, _, k in c)


def test_sts_needs_steady_and_unusual(f):
    def pair(wobble=0.0, lengths=(200, 200)):
        f.engine.pairs.clear(); f.engine.recent.clear()
        for m, l in zip((636000001, 538000001), lengths): f.on_message(static(m, T0, name=str(m), length=l))
        for i in range(30):
            for m, d in ((636000001, 0), (538000001, .001 + wobble * (i % 2))): f.on_message(pos(m, T0 + i * 300, MID[0], MID[1] + d, sog=.3, nav=1))
            f.engine.sweep_pairs(T0 + i * 300)
        f.v.clear()
        return [x[2] for x in raised(f) if x[1] == "sts"]
    assert run(pair) == [2] and run(lambda: pair(.004)) == [] and run(lambda: pair(lengths=(90, 250))) == [1]          # drifting past; bunkering
    for _ in range(9): f.engine.base.stopped(*MID)
    assert run(pair) == []                                                                                         # an anchorage


def test_baseline():
    from detection.baseline import Baseline
    b = Baseline()
    for i in range(40): b.moved((T0 + i * 900, 45.1, -35.1), 45.1, -35.1, T0 + (i + 1) * 900)
    assert b.usual(45.1, -35.1) > .9 and b.usual(10, 10) == .5 and b.loss(45.1, -35.1) < .02
    b.moved((T0, 45.1, -35.1), 45.1, -34.1, T0 + 5 * 900); assert sum(m for _, m, _ in b.rx.values()) == 4            # the four quarter hours in between were missed
    for _ in range(9): b.lost(45.1, -35.1)
    assert b.loss(45.1, -35.1) > .1
    b.stopped(45.1, -35.1); c = Baseline(); c.restore(b.dump())
    assert c.rx.keys() == b.rx.keys() and c.waiting(45.12, -35.1) == 1 and c.waiting(46, -35) == 0
    for _ in range(200): c.fade()
    assert not c.rx and not c.stops


def test_risk_is_explained_capped_and_fades():
    from detection.risk import BEHAVIOUR, WEAK, score
    from ontology.models import Vessel
    v, now = Vessel(250000001), int(time.time())
    v.type, v.static_ts, v.imo, v.length = 2, now, 9074729, 200
    def s(grade, days=0, kinds=("dark",), listing=None): v.events, v.grade = {k: now - days * 86400 for k in kinds}, {k: grade for k in kinds}; return score(v, listing)
    assert s(1)[0] < 6 and s(3)[0] < 20 and s(2, 1)[0] > s(2, 15)[0] > 0 == s(2, 31)[0]
    every = ("dark", "sts", "cable", "loiter", "jump", "absent", "identity")
    assert s(1, kinds=every)[0] <= WEAK and s(4, kinds=every)[0] == BEHAVIOUR < 50
    n, why = s(3, 2, every, {"risk": "sanction", "match": "imo"}); assert n == 100 == sum(p for p, _ in why) or n == min(100, sum(p for p, _ in why)) and all(t for _, t in why)


def test_stale_alerts_close_and_touched_ones_stay(f):
    now = int(time.time())
    for sev, days, who in ((1, 4, None), (2, 4, None), (2, 8, None), (3, 8, None), (1, 9, "ann")):
        db.write("INSERT INTO alerts(ts,type,severity,mmsi,name,lat,lon,title,details,assignee) VALUES(?,'loiter',?,1,'X',0,0,'t','{}',?)", (now - days * 86400, sev, who))
    f.engine._stale(now)
    r = db.read("SELECT status,disposition,details FROM alerts ORDER BY id")
    assert [x["status"] for x in r] == ["closed", "open", "closed", "open", "open"] and r[0]["disposition"] is None and "not checked" in r[0]["details"]


def test_first_start_on_an_old_database(f):
    """Tracks teach reception; open alerts of the first version are judged again, touched ones are left alone."""
    now = int(time.time())
    def add(kind, details, status="open", lat=45.0, lon=-35.0): return db.write("INSERT INTO alerts(ts,type,severity,mmsi,name,lat,lon,title,details,status) VALUES(?,?,2,250000001,'X',?,?,'t',?,?)", (now - HOUR, kind, lat, lon, details, status))
    line = add("dark", '{"last_seen": 1, "sog": 10, "gap_hours": 4, "moved_nm": 40, "reappeared": [45, -34]}')
    odd = add("dark", '{"last_seen": 1, "sog": 10, "gap_hours": 13, "moved_nm": 3, "reappeared": [45, -35]}')
    never, mine = add("dark", '{"last_seen": 1, "sog": 10}'), add("dark", '{"last_seen": 1}', "ack")
    wait = add("loiter", "{}", lat=45.0, lon=-34.0)
    db.write("INSERT INTO vessels(mmsi,klass,length,ts,static_ts,name,imo,type) VALUES(250000001,'A',200,?,?,'X',0,2)", (now, now))
    def go():
        for m in range(6):
            for i in range(24): f.on_message(pos(250000010 + m, now - 8 * HOUR + i * 900, 45 + .01 * m, -35 + (i % 2) * .2)); f.on_message(pos(250000020 + m, now - 8 * HOUR + i * 900, 45, -34 + .001 * m, sog=0))
    run(go); f.save_now(); raised(f)
    g = Fleet(); g.load(); g.engine = Engine(g); g.engine.load(); db.write("DELETE FROM kv WHERE k='alert_rules'")
    asyncio.run(g.engine.prepare())
    s = {r["id"]: (r["status"], r["disposition"]) for r in db.read("SELECT id,status,disposition FROM alerts")}
    assert g.engine.base.usual(45, -34.9) > .8 and g.engine.base.waiting(45, -34) >= 6
    assert s[line] == ("closed", "explained") and s[odd] == ("open", None) and s[never] == ("closed", "unverified") and s[mine] == ("ack", None) and s[wait] == ("closed", "explained")
    assert g.v[250000001].grade == {"dark": 2} and db.get("alert_rules") == 2


def test_failed_save_loses_nothing(f, monkeypatch):
    run(lambda: [f.on_message(pos(250000001, T0 + i * 600, 45 + i * .1, -35)) for i in range(9)])
    ok = f._store
    monkeypatch.setattr(f, "_store", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(OSError): asyncio.run(f.save())
    f.on_message(pos(250000001, T0 + 6000, 46, -35)); monkeypatch.setattr(f, "_store", ok); asyncio.run(f.save())
    p = f.track(250000001, T0, T0 + 7000); assert len(p) == 10 and p == sorted(p) and db.read("SELECT 1 FROM vessels")


def test_regions_and_settled_alerts(f):
    now = int(time.time())
    run(lambda: f.on_message(pos(250000001, now - 60, 51, 1.5)))
    r = f.regions(); assert r["Dover Strait"]["total"] == 1 and sum(x["total"] for x in r.values()) == 1
    for d in ("explained", "benign", None): db.write("INSERT INTO alerts(ts,type,severity,mmsi,mmsi2,disposition) VALUES(?,'sts',2,5,?,?)", (now, 250000001, d))
    db.write("INSERT INTO alerts(ts,type,severity,disposition) VALUES(?,'unseen',2,NULL)", (now,))
    f.load_events(); assert f.v[250000001].grade == {"sts": 2}
    db.write("UPDATE alerts SET disposition='unverified'"); f.load_events(); assert not f.v[250000001].events


def test_api():
    from fastapi.testclient import TestClient
    os.environ["ADMIN_PASSWORD"] = "correct-horse-battery"
    import main
    main.reference.fetch_listings = main.reference.fetch_hazards = lambda: (_ for _ in ()).throw(RuntimeError("offline test"))
    with TestClient(main.app) as c:
        for p in ("/api/live", "/api/vessels", "/api/alerts", "/api/pulse", "/api/system", "/api/users", "/api/analytics", "/api/audit", "/api/zones", "/api/search?q=ab"):
            assert c.get(p).status_code == 401, p
        assert c.post("/api/analyst", json={"messages": [{"role": "user", "content": "hi"}]}).status_code == 401
        assert c.post("/api/login", json={"username": "admin", "password": "nope"}).status_code == 401
        assert c.post("/api/login", json={"username": "admin", "password": "correct-horse-battery"}).status_code == 200
        main.fleet.on_message(static(250000001, int(time.time()), name="=EVIL()")); main.fleet.on_message(pos(250000001, int(time.time()), 53.5, -5.2))
        b = c.get("/api/live").content
        assert len(b) == 8 + 20 * int.from_bytes(b[4:8], "little") and len(b) >= 28
        assert c.get("/api/vessels/250000001").json()["flag"] == "IE"
        assert "'=EVIL()" in c.get("/api/vessels.csv").text
        assert c.post("/api/zones", json={"name": "z", "ring": [[0, 0], [1, 0], [1, 1]]}).status_code == 200
        for p in ("/api/pulse", "/api/analytics", "/api/system", "/api/audit", "/api/vessels?sort=flag", "/api/search?q=evil", "/api/layers/interference", "/healthz", "/api/vessels/250000001/track"):
            assert c.get(p).status_code == 200, p
        assert c.get("/api/vessels?sort=__class__").status_code == 422
        for p in ("live?s=nan", "names?s=0&w=inf&n=1&e=1", "vessels/99999999999999999999", "alerts/99999999999999999999", "alerts?since=99999999999999999999", "vessels/250000001/track?hours=nan", "replay?s=nan&w=0&n=1&e=1&start=1&end=2"):
            assert c.get("/api/" + p).status_code == 422, p
        assert c.post("/api/zones", content='{"name": "z", "ring": [[NaN, 0], [1, 0], [1, 1]]}', headers={"content-type": "application/json"}).status_code == 422
        main.db.write("INSERT INTO alerts(ts,type,severity,mmsi,name,lat,lon,title,details) VALUES(?,'unseen',2,NULL,'Unidentified ship',1,1,'=1+1',NULL)", (int(time.time()),))
        i = c.get("/api/alerts?type=unseen").json()["items"][0]; assert i["mmsi"] is None and i["flag"] == "" and i["details"] == {}
        assert c.get(f"/api/alerts/{i['id']}").status_code == 200 and "'=1+1" in c.get("/api/alerts.csv").text and c.get("/api/alerts?q=unident").json()["total"] == 1
        assert c.post(f"/api/alerts/{i['id']}", json={"status": "closed", "disposition": "benign"}).status_code == 200
        o = c.get("/api/overview").json(); assert o["ships"] >= 1 and len(o["alerts_series"]) == 24 and set(o["alerts_by_severity"]) == set("1234") and o["areas"][0]["usual"] is None
        assert c.get("/api/live?w=170&e=190").status_code == 200 and c.get("/api/replay?s=50&w=-10&n=56&e=0&start=%d&end=%d" % (time.time() - 3600, time.time())).status_code == 200
        assert c.post("/api/password", json={"old": "correct-horse-battery", "new": "something-else-1"}).status_code in (404, 405)
        c.post("/api/users", json={"name": "bob", "role": "viewer", "password": "0123456789a"}); c.post("/api/logout")
        c.post("/api/login", json={"username": "bob", "password": "0123456789a"})
        assert c.get("/api/users").status_code == 403 and c.put("/api/watch/250000001", json={}).status_code == 403


def test_sanctioned_ship_in_area(f):
    f.set_listings([{"id": "x", "imo": 9074729, "mmsi": None, "name": "BAD SHIP", "risk": "sanction", "datasets": "us_ofac_sdn", "flag": "", "url": ""}])
    def go():
        f.on_message(static(250000001, T0, 9074729))
        for i in range(3): f.on_message(pos(250000001, T0 + 60 + i * 60, 51, 1.5))
    run(go); assert [x[1] for x in raised(f)] == ["listed"]


def test_live_deltas_include_late_arrivals(f):
    import struct, time
    from ontology.models import Vessel
    now, world = int(time.time()), (-90, -180, 90, 180)
    v = f.v[1] = Vessel(1); v.lat, v.lon, v.ts = 1, 1, now - 1200            # as loaded from disk
    count = lambda since: struct.unpack("<I", f.snapshot(world, since)[4:8])[0]
    assert count(0) == 1 and count(now - 60) == 0
    run(lambda: f.on_message(pos(250000001, now - 500, 45, -35)))             # heard 500 s ago, delivered now
    assert count(now - 60) == 1


def test_access_log(monkeypatch):
    import main, notify
    from api import access, auth
    from fastapi.testclient import TestClient
    sent = []
    access._told.clear(); auth._fails.clear()
    monkeypatch.setattr(notify, "send", sent.append)
    db.write("INSERT OR REPLACE INTO users VALUES('sam','viewer',?,0)", (auth.hash_password("sam-password-1"),))
    db.write("INSERT OR REPLACE INTO users VALUES('boss','admin',?,0)", (auth.hash_password("boss-password-1"),))
    a, b = TestClient(main.app), TestClient(main.app)                    # no lifespan: endpoints only
    a.headers["user-agent"] = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0) AppleWebKit Version/18.0 Mobile Safari/604.1"
    assert a.post("/api/login", json={"username": "sam", "password": "nope"}).status_code == 401
    assert a.post("/api/login", json={"username": "hunter2-secret", "password": "x"}).status_code == 401
    assert a.post("/api/login", json={"username": "sam", "password": "sam-password-1"}).status_code == 200
    assert a.get("/api/me").status_code == 200 and a.get("/api/access").status_code == 403
    assert len(sent) == 2 and "wrong password (sam)" in sent[0] and "sam signed in" in sent[1] and "Safari on iPhone" in sent[1] and "First" in sent[1]
    for v in access._open.values(): v["last"] -= 7200                       # comes back two hours later
    db.write("UPDATE access SET last=last-7200")
    a.get("/api/me"); a.get("/api/me")
    assert len(sent) == 3 and "sam is back" in sent[2]
    b.post("/api/login", json={"username": "boss", "password": "boss-password-1"})
    r = b.get("/api/access?user=sam").json()
    assert [x["event"] for x in r["items"]] == ["return", "login", "failed"] and r["items"][0]["online"]
    assert "hunter2" not in b.get("/api/access.csv").text
    access._open.clear(); a.get("/api/me"); assert len(sent) == 4          # a server restart is not a new visit
    b.post("/api/users/sam/signout"); assert a.get("/api/me").status_code == 401


def test_a_refusal_is_respected(monkeypatch):
    import httpx
    from ingestion import openwaters as o
    n = []
    def answer(q): n.append(q.url.path); return httpx.Response(429, headers={"Retry-After": "600"})
    monkeypatch.setattr(o, "_http", httpx.Client(base_url="https://x", transport=httpx.MockTransport(answer))); monkeypatch.setitem(o._held, "until", 0.0)
    for _ in range(5):
        with pytest.raises(o.Busy): o.lookup(250000001)
    assert len(n) == 1 and 590 < o._held["until"] - time.time() < 620


def test_every_authority_listing_a_ship_counts(f):
    row = lambda i, risk, ds, mmsi=None: {"id": i, "imo": 9074729, "mmsi": mmsi, "name": i.upper(), "risk": risk, "datasets": ds, "flag": "", "url": "", "aliases": ""}
    f.set_listings([row("uk", "sanction", "gb_fcdo_sanctions"), row("ua", "mare.shadow;poi", "ua_war_sanctions", 250000001)])       # the weaker entry comes last
    run(lambda: f.on_message(static(250000001, T0, 9074729)))
    m = f.match(f.v[250000001]); assert "sanction" in m["risk"].split(";") and {"gb_fcdo_sanctions", "ua_war_sanctions"} <= set(m["datasets"].split(";"))
    assert f.v[250000001].risk >= 70 and f.l_mmsi[250000001] in f.listings


def test_a_small_boat_using_a_tankers_number_is_unconfirmed(f):
    f.set_listings([{"id": "x", "imo": 9074729, "mmsi": 273000001, "name": "BIG TANKER", "risk": "sanction", "datasets": "gb_fcdo_sanctions", "flag": "", "url": "", "aliases": ""}])
    run(lambda: (f.on_message(static(273000001, T0, 9074729, name="BIG TANKER", length=250)), f.on_message(static(563000001, T0 + 5, 9074729, 37, "FAIR WINDS", 14))))
    assert f.match(f.v[273000001])["match"] == "imo" and f.match(f.v[563000001])["match"] == "imo?"
    f.set_listings([{"id": "y", "imo": 9241061, "mmsi": None, "name": "SHADOW", "risk": "mare.shadow", "datasets": "ua_war_sanctions", "flag": "", "url": "", "aliases": ""}])
    def near(risk_only):
        f.on_message(static(273000002, T0, 9241061, name="SHADOW")); f.on_message(pos(273000002, T0 + 60, *MID, sog=0)); f.v[273000002].risk = 90
        return f.engine._listed_near([MID], f.v[273000001], T0, T0 + 600)
    assert run(lambda: near(1)) is None                                      # a high score is not a sanction


def test_an_alert_dated_in_the_past_is_still_picked_up():
    from api.data import alerts_query
    ids = [db.write("INSERT INTO alerts(ts,type,severity,title,details,status) VALUES(?,'dark',1,'x','{}','open')", (t,)) for t in (T0 + 900, T0 - 9000)]
    got = {r["id"] for r in db.read("SELECT id FROM alerts ORDER BY id DESC LIMIT 2")}; first, late = sorted(got)
    assert [x["id"] for x in alerts_query(after=first)["items"]] == [late]
    db.write("DELETE FROM alerts WHERE id IN (?,?)", (first, late))


def test_request_limits():
    import main
    from fastapi.testclient import TestClient
    c = TestClient(main.app)
    r = c.post("/api/login", json={"username": "a" * 5000, "password": "x"})
    assert r.status_code == 422 and len(r.content) < 500                    # errors never repeat the input
    r = c.post("/api/login", json={"username": "a" * 2_000_000, "password": "x"})
    assert r.status_code == 413 and len(r.content) < 100
    assert c.post("/api/login", content=iter([b"{}"])).status_code == 413    # no stated length
