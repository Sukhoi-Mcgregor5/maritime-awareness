"""Detection, parsing and storage tests on synthetic traffic. Run: python -m pytest tests"""

import asyncio
import os
import tempfile
import time

os.environ["DB_PATH"] = tempfile.mkdtemp() + "/t.db"
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"

import pytest
from database import db
from detection.engine import Engine
from fleet import Fleet, unpack
from ingestion.ais import parse
from ingestion.reference import parse_listings
from ontology.geo import in_polygon, nearest_cable, nm, on_cable, shore_nm
from ontology.models import flag_of, valid_imo, vessel_type

T0 = int(time.time()) - 6 * 3600
MID = (45.0, -35.0)      # mid-Atlantic, 250+ NM offshore


@pytest.fixture
def f():
    for t in ("alerts", "vessels", "tracks", "identity", "listings", "zones", "watch"): db.write(f"DELETE FROM {t}")
    x = Fleet(); x.engine = Engine(x); x.engine.load(); x.feed("test"); x.sources["test"].update(up=True, since=T0 - 7200)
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


def _gap(f, others):
    def go():
        f.on_message(static(636000001, T0))
        for i in range(40): f.on_message(pos(636000001, T0 + i * 60, MID[0], MID[1] + i * .004, sog=10))
        end = T0 + 40 * 60 + 100 * 60
        for t in range(T0, end, 300):
            for k in range(others):
                for c in range(-1, 3): f.on_message(pos(538000100 + k * 10 + c, t, 45.2, -34.5 + c, sog=0, name="o"))
        f.sources["test"]["last"] = end
        f.engine.sweep_gaps(end)
        return end
    return run(go)


def test_gap_needs_coverage(f):
    _gap(f, 0); assert not [x for x in raised(f) if x[1] == "dark"]      # silence alone may be a hole in coverage


def test_gap(f):
    _gap(f, 4); assert [x[3] for x in raised(f) if x[1] == "dark"] == [636000001]


def test_gap_ignored_after_our_outage(f):
    f.sources["test"]["since"] = T0 + 3600; _gap(f, 4); assert not [x for x in raised(f) if x[1] == "dark"]


def test_leaving_an_analysed_area_is_not_a_gap(f):
    from detection import engine
    engine.SOURCE_BOXES["test"] = [(44, -36, 46, -34.8)]
    try: _gap(f, 4)
    finally: del engine.SOURCE_BOXES["test"]
    assert not [x for x in raised(f) if x[1] == "dark"]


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


def test_identity_and_loiter_and_zone(f):
    run(lambda: (f.on_message(static(250000001, T0, 9074729)), f.on_message(static(250000001, T0 + 60, 9241061))))
    assert [x[1] for x in raised(f)] == ["identity"]
    db.write("INSERT INTO zones(name,ring,on_enter,on_exit,types,listed_only,severity) VALUES('Z','[[-36,44],[-34,44],[-34,46],[-36,46]]',1,0,'',0,2)")
    f.engine.load_zones()
    def go():
        f.on_message(pos(250000001, T0 + 100, 45, -33.9))
        for i in range(60): f.on_message(pos(250000001, T0 + 1200 + i * 300, 45, -34.1, sog=.5))
    run(go)
    assert sorted(x[1] for x in raised(f)) == ["loiter", "zone"]


def test_cable():
    lat, lon = 51.0, -20.0
    while not on_cable(lat, lon): lat -= .02
    assert nearest_cable(lat, lon)[1] < 6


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


def test_request_limits():
    import main
    from fastapi.testclient import TestClient
    c = TestClient(main.app)
    r = c.post("/api/login", json={"username": "a" * 5000, "password": "x"})
    assert r.status_code == 422 and len(r.content) < 500                    # errors never repeat the input
    r = c.post("/api/login", json={"username": "a" * 2_000_000, "password": "x"})
    assert r.status_code == 413 and len(r.content) < 100
    assert c.post("/api/login", content=iter([b"{}"])).status_code == 413    # no stated length
