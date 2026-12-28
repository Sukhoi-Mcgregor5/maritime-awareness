"""Port calls, cargo and fuel estimates, destinations, sea routes and the two alerts, on real ship sizes and invented tracks."""

import os
import tempfile
import time
from math import cos, radians

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import pytest
from database import db
from detection import voyage
from fleet import BUCKET, POINT, fleet
from ingestion import weather
from ontology import ports, searoute, ships
from ontology.geo import nm
from ontology.models import Vessel

HOUR = 3600
NOW = int(time.time())


# ---------------------------------------------------------------- ships
# Real ships: kind, length, beam, laden draught, published deadweight, allowed error.
REAL = [("Ever Given", "container", 400, 58.8, 16.0, 199629, .1), ("Sirius Star", "tanker", 332, 58, 21, 318000, .1), ("Aframax Rio", "tanker", 247, 42, 14.5, 107100, .1), ("Tutor", "bulk", 229, 32, 14, 82357, .15),
        ("Wakashio", "bulk", 300, 50, 18, 203000, .15), ("Arklow Rebel", "general", 90, 14, 5.68, 4485, .3), ("Huashan", "gas", 295, 45, 11.5, 91753, .1)]


@pytest.mark.parametrize("name,kind,L,B,T,dwt,err", REAL, ids=[r[0] for r in REAL])
def test_real_ships(name, kind, L, B, T, dwt, err):
    h = ships.hull(kind, L, B, T)
    low, mid, high = h["deadweight"]
    assert abs(mid / dwt - 1) <= err and low < dwt < high * 1.03
    full, empty = ships.load(h, L, T), ships.load(h, L, h["draught"][1] * .5)
    assert full["state"] == "laden" and .7 * dwt < full["cargo"][1] < 1.1 * dwt and full["cargo"][0] <= full["cargo"][1] <= full["cargo"][2]
    assert empty["state"] in ("ballast", "light")
    if empty["state"] == "ballast": assert empty["cargo"][1] == 0


def test_fuel_is_plausible_and_rises_steeply_with_speed():
    vlcc = ships.hull("tanker", 332, 58, 21)
    low, mid, high = ships.burn(vlcc, 12, 21)
    assert low < mid < high and 50 < mid < 100          # laden VLCCs are reported at roughly 50 to 90 t a day at 12 to 13 kn
    assert ships.burn(vlcc, 14, 21)[1] > 1.3 * mid and ships.burn(vlcc, 1, 21) is None
    assert ships.idle(vlcc)[1] < 25


def test_kind_is_a_ranked_guess():
    top = lambda *a: ships.kinds(*a)[0]
    assert top(1, 400, 59, 14.5)[0] == "container" and top(2, 295, 46, 9.3)[0] == "gas" and top(2, 332, 58, 20.5)[0] == "tanker" and top(1, 292, 45, 18.1)[0] == "bulk"
    assert ships.kinds(1, 0, 0, 0) == [] and ships.kinds(3, 60, 10, 4) == []
    assert ships.inland(1, 0, 110, 11, 3, "NL") and not ships.inland(1, 9107394, 99, 16, 4.8, "CY")


# ---------------------------------------------------------------- destinations
@pytest.mark.parametrize("raw,code", [("NLRTM", "NLRTM"), ("NL RTM", "NLRTM"), ("CN SHG>SG SIN", "SGSIN"), ("BEANR >> TRISK", "TRISK"), ("ROTTERDAM", "NLRTM"), ("EG_PSD", "EGPSD"), ("US HOU", "USHOU"), ("SINGAPORE EOPL", "SGSIN"),
                                      ("AEPB", "SGSIN"), ("GB LIV", "GBLIV"), ("SUEZ CANAL", "EGSUZ"), ("QINGDAO,CHINA", "CNTAO"), ("ANR.BELGIUM", "BEANR")])
def test_destinations(raw, code):
    d = ports.parse(raw, 1.2, 103.8)
    assert d["kind"] == "port" and d["port"].code == code and d["confidence"] == "high"


@pytest.mark.parametrize("raw,kind", [("FOR ORDERS", "orders"), ("OPEN SEA FOR ORDERS", "orders"), ("", "none"), ("GULF OF FINLAND", "unread"), ("MAGALLANES STRAIT", "unread"), ("@@@@", "none"), ("XQZWV", "unread"), ("<script>", "unread")])
def test_not_ports(raw, kind):
    d = ports.parse(raw, 50, 0)
    assert d["kind"] == kind and d["port"] is None


def test_crew_eta_has_no_year():
    t = time.gmtime(NOW + 86400 * 3)
    assert abs(voyage.eta_time(time.strftime("%m-%d %H:%M", t), NOW) - (NOW + 86400 * 3)) < 60
    jan = 1798700000            # 30 December 2026
    assert time.gmtime(voyage.eta_time("01-04 01:00", jan)).tm_year == 2027
    assert voyage.eta_time("00-00 24:60") is None and voyage.eta_time("") is None and voyage.eta_time("02-30 10:00") is None


# ---------------------------------------------------------------- sea routes, against published distances
@pytest.mark.parametrize("a,b,ship,miles", [("SGSIN", "NLRTM", (300, 45, 14), 8300), ("CNSHA", "USLAX", None, 5700), ("NLRTM", "USNYC", None, 3300), ("SARTA", "NLRTM", (332, 58, 20.9), 11200)])
def test_sea_distance(a, b, ship, miles):
    p, q = ports.by_code(a), ports.by_code(b)
    r = searoute.route(p.lat, p.lon, q.lat, q.lon, ship)
    assert abs(r["nm"] / miles - 1) < .1 and len(r["path"]) < 200
    if a == "SARTA": assert "Suez Canal" not in r["via"]        # too deep for it


@pytest.mark.parametrize("code", ["GBSOU", "KRYOS", "JPTYO", "UYNVP", "RUTAM", "RULED"])
def test_ports_behind_narrow_water_are_reachable(code):
    p = ports.by_code(code)
    assert searoute.route(47, -8, p.lat, p.lon)["nm"] > 100


def test_reach_gives_distance_and_way():
    p = ports.by_code("NLRTM")
    distance, way = searoute.reach(p.lat, p.lon, 1500)
    d = distance(36.0, -6.5)        # off Cadiz
    assert 1150 < d < 1500 and distance(-30, 0) is None
    w = way(36.0, -6.5)
    assert nm(*w[0], 36, -6.5) < 20 and nm(*w[-1], p.lat, p.lon) < 25


# ---------------------------------------------------------------- tracks
def lay(mmsi, legs, end=NOW - 3 * HOUR, step=900):
    """Stores a track ending at `end`. legs: (hours, lat, lon, lat, lon, knots, scatter in NM)."""
    n = sum(int(l[0] * HOUR / step) for l in legs)
    t, rows, k = end - n * step, {}, 0
    for hours, a, b, c, d, sog, wob in legs:
        m = int(hours * HOUR / step)
        for i in range(m):
            k += 1
            off = wob * (1 if k % 2 else -1) / 60
            lat, lon = a + (c - a) * i / m + off, b + (d - b) * i / m + off / cos(radians(a))
            rows.setdefault(t // BUCKET, bytearray()).extend(POINT.pack(t, round(lat * 1e5), round(lon * 1e5), round(sog * 10), 900))
            t += step
    db.write("INSERT OR REPLACE INTO tracks(bucket,mmsi,data) VALUES(?,?,?)", [(b, mmsi, bytes(x)) for b, x in rows.items()], many=True)


def add(mmsi, **k):
    v = Vessel(mmsi)
    base = dict(name=f"SHIP {mmsi}", imo=9074729, type=2, length=250, beam=44, draught=14.0, klass="A", lat=52.0, lon=3.0, sog=11.0, ts=NOW, static_ts=NOW, first_seen=NOW - 9 * 86400)
    for a, b in (base | k).items(): setattr(v, a, b)
    fleet.v[mmsi] = v
    db.write("INSERT OR REPLACE INTO vessels(mmsi,name,imo,type,length,beam) VALUES(?,?,?,?,?,?)", (mmsi, v.name, v.imo, v.type, v.length, v.beam))
    return v


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    keep = dict(fleet.v)
    fleet.v.clear()
    for t in ("tracks", "stops", "voyage_log", "alerts", "vessels"): db.write(f"DELETE FROM {t}")
    monkeypatch.setattr(voyage, "tracker", voyage.Tracker())
    voyage._known.clear(); voyage._cache.clear(); voyage._arrivals.clear()
    yield
    fleet.v.clear(); fleet.v.update(keep)
    for t in ("tracks", "stops", "voyage_log", "alerts", "vessels"): db.write(f"DELETE FROM {t}")


BERTH, ANCHOR, SEA = (51.95, 4.05), (51.98, 3.75), (54.5, 3.5)          # Europoort, the anchorage off it, and the open North Sea


def test_a_berth_an_anchorage_a_pause_and_a_passage():
    add(244000001)
    lay(244000001, [(4, 52.6, 3.0, *ANCHOR, 10, 0), (9, *ANCHOR, *ANCHOR, .2, .07), (2, *ANCHOR, *BERTH, 6, 0), (20, *BERTH, *BERTH, 0, .002), (6, *BERTH, 52.8, 3.2, 10, 0)])
    add(244000002)          # passes the port and slows for one hour
    lay(244000002, [(5, 51.6, 3.0, 52.0, 3.6, 10, 0), (1, 52.0, 3.6, 52.0, 3.6, .3, .01), (6, 52.0, 3.6, 53.0, 4.2, 10, 0)])
    assert voyage.tracker.run() == 2
    got = {r["kind"]: r for r in db.read("SELECT * FROM stops")}
    assert set(got) == {"anchorage", "berth"} and {r["mmsi"] for r in got.values()} == {244000001}
    assert abs((got["berth"]["left"] - got["berth"]["arrived"]) / HOUR - 20) < 1 and "otterdam" in got["berth"]["port"]
    assert voyage.tracker.run() == 0, "reading again adds nothing"
    calls = voyage.summary(244000001)["calls"]
    assert [c["kind"] for c in calls] == ["berth", "anchorage"] and calls[1]["port"].startswith("Anchorage off"), "newest first"


def test_a_stop_survives_a_restart_and_a_gap():
    add(244000003)
    lay(244000003, [(10, *BERTH, *BERTH, 0, .002)], end=NOW - 20 * HOUR)
    voyage.tracker.run((NOW - 20 * HOUR) // BUCKET); voyage.tracker.save(NOW)
    voyage.tracker = t = voyage.Tracker(); t.load()
    lay(244000003, [(8, *BERTH, *BERTH, 0, .002), (3, *BERTH, 52.4, 3.6, 10, 0)])
    t.run()
    r = db.read("SELECT * FROM stops")
    assert len(r) == 1 and 23 < (r[0]["left"] - r[0]["arrived"]) / HOUR < 28 and r[0]["gap"] > 6 * HOUR


def test_stop_in_progress_is_shown_open():
    add(244000004, sog=0)
    lay(244000004, [(12, *BERTH, *BERTH, 0, .002)])
    voyage.tracker.run()
    c = voyage.summary(244000004)["calls"]
    assert len(c) == 1 and c[0]["left"] is None and c[0]["action"] == "unknown"


def test_draught_history_gives_loaded_and_unloaded():
    v = add(244000005, draught=8.0, static_ts=NOW - 60 * HOUR)
    assert voyage.poll([v]) and not voyage.poll([v]), "writes only changes"
    lay(244000005, [(10, *BERTH, *BERTH, 0, .002), (4, *BERTH, 52.6, 3.4, 10, 0)])
    v.draught, v.static_ts = 14.2, NOW - 6 * HOUR
    voyage.poll([v]); voyage.tracker.run()
    c = voyage.summary(244000005)["calls"][0]
    assert (c["draught_in"], c["draught_out"], c["action"]) == (8.0, 14.2, "loaded")


# ---------------------------------------------------------------- alert: draught changed at sea
def at_sea(m, new=8.5, port=False, heard=NOW, imo=9074729):
    """A laden tanker that calls at a port, sails, stops 10 h far offshore, then reports a new draught."""
    v = add(m, draught=new, static_ts=heard, lat=55.2, lon=3.6, imo=imo)
    lay(m, [(10, *BERTH, *BERTH, 0, .002), (15, *BERTH, *SEA, 10, 0), (10, *SEA, *SEA, .3, .08), (10, *SEA, 55.6, 3.6, 9, 0), *([(6, *BERTH, *BERTH, 0, .002)] if port else [])], end=NOW - 2 * HOUR)
    voyage.tracker.run()
    db.write("INSERT INTO voyage_log VALUES(?,?,?,?,?,?,?)", [(m, "draught", NOW - 33 * HOUR, 14.8, None, 0, 0), (m, "draught", NOW - 9 * HOUR, new, NOW - 20 * HOUR, 0, 0)], many=True)
    voyage.poll([v]); voyage._known[m][2] = heard
    return [f for f in voyage.findings(NOW) if f["kind"] == "draught"]


def test_draught_alert_when_well_supported():
    f = at_sea(244000010)
    assert len(f) == 1 and f[0]["severity"] == 2 and "14.8 to 8.5 m" in f[0]["title"] and f[0]["details"]["about_tonnes"] > 20000 and "ballast" in f[0]["details"]["note"]
    db.write("INSERT INTO alerts(ts,type,severity,mmsi,title,lat,lon) VALUES(?,?,?,?,?,?,?)", (NOW, "draught", 2, 244000010, "x", 0, 0))
    assert voyage.findings(NOW) == [], "never twice for the same change"


@pytest.mark.parametrize("change", [dict(new=14.0), dict(new=2.0), dict(heard=NOW - 8 * HOUR), dict(imo=123)], ids=["too small", "impossible", "heard only once", "no valid IMO"])
def test_no_draught_alert(change): assert at_sea(244000011, **change) == []


def test_no_draught_alert_when_a_port_could_have_been_missed():
    pts = [(0, 52.2, 3.6), (HOUR, 52.2, 3.7), (9 * HOUR, 52.3, 3.7)]
    assert voyage._unseen_port(pts) and not voyage._unseen_port([(i * HOUR, 55.0, 3.0) for i in range(9)])


# ---------------------------------------------------------------- alert: U-turn
def out_and_back(m, back=True, **k):
    """Westwards across the Bay of Biscay latitudes towards New York for 15 h, then 15 h east again (or straight on)."""
    voyage.tracker = voyage.Tracker()
    v = add(m, dest="USNYC", lat=47.0, lon=-14.0 if back else -24.0, sog=12.0, **k)
    lay(m, [(15, 47, -12, 47, -17, 13, 0), (15, 47, -17, 47, -12.5 if back else -22, 12, 0)], end=NOW - HOUR)
    voyage.tracker.run()
    return [f for f in voyage.findings(NOW) if f["kind"] == "deviation"]


def test_u_turn_is_found():
    f = out_and_back(244000020)
    assert len(f) == 1 and f[0]["severity"] == 1 and f[0]["details"]["destination"].startswith("New York") and f[0]["details"]["course_change"] > 150 and "could not be checked" in f[0]["details"]["note"]


def test_no_u_turn_alert_when_it_sails_on_waits_or_changes_destination(monkeypatch):
    assert out_and_back(244000021, back=False) == []
    assert out_and_back(244000022, static_ts=NOW - 20 * HOUR) == [], "the destination was not repeated after the turn"
    f = out_and_back(244000023); assert f
    fleet.v[244000023].dest = "NLRTM"; assert voyage.turned(NOW) == []
    fleet.v[244000023].dest = "USNYC"; assert voyage.turned(NOW)
    monkeypatch.setattr(weather, "series", lambda *a: [{"ts": f[0]["details"]["turned"] + i * HOUR, "wind_kn": 45, "gust_kn": 60, "wave_m": 7} for i in range(24)])
    assert voyage.turned(NOW) == [], "a storm explains it"


# ---------------------------------------------------------------- arrivals
def storm(lat, lon, past=0, days=7, high=6.5): return [{"ts": NOW + i * HOUR, "wind_kn": 45 if i < 72 else 8, "gust_kn": 60, "wave_m": high if i < 72 else 1} for i in range(days * 24)]


def test_arrivals_with_and_without_a_storm(monkeypatch):
    add(244000030, dest="NLRTM", lat=49.5, lon=-6, sog=12.0, name="NEAR"); add(244000031, dest="NL RTM", lat=30, lon=-17, sog=12.0, name="FAR"); add(244000032, dest="SGSIN", lat=49.5, lon=-6)
    add(244000033, dest="ROTTERDAM", lat=52.0, lon=4.0, sog=0.1); add(244000034, dest="ROTTERDAM", lat=52.3, lon=3.6, sog=12.0, ts=NOW - 20 * HOUR)
    r = voyage.arrivals("Rotterdam")
    assert r["port"]["code"] == "NLRTM" and [x["name"] for x in r["items"]] == ["NEAR", "FAR"] and r["waiting"] == 1 and r["due"] == 1
    assert all(x["risk"] == "unknown" for x in r["items"]) and "no answer" in r["note"], "says so when there is no weather"
    voyage._arrivals.clear(); asked = []
    monkeypatch.setattr(weather, "series", lambda *a: asked.append(a) or storm(*a))
    near, far = voyage.arrivals("NLRTM")["items"]
    assert near["risk"] == "high" and near["delay_h"][1] >= 12 and far["risk"] != "unknown" and len(asked) <= voyage.POINTS + 1
    assert far["holds"]["risk"] == "high" and far["holds"]["delay_h"][1] >= far["delay_h"][1]
    assert voyage.arrivals("Nowhereville")["port"] is None


# ---------------------------------------------------------------- what the screen and the other modules get
def test_summary_shape_and_honesty():
    add(244000040, dest="NLRTM", eta="", lat=50.2, lon=-1.0)
    s = voyage.summary(244000040)
    assert {"calls", "facts", "destination"} <= set(s)
    for f in s["facts"]:
        assert {"key", "label", "value", "low", "high", "unit", "basis", "confidence", "why"} <= set(f) and f["basis"] in ("reported", "estimated", "inferred", "unknown") and f["confidence"] in ("low", "medium", "high") and f["why"]
        assert (f["low"] is None) == (f["high"] is None) and (f["low"] is None or f["low"] <= f["high"])
    by = {f["key"]: f for f in s["facts"]}
    assert all(by[k]["basis"] == "unknown" for k in ("manifest", "bunkers", "crew_list")) and by["loading"]["value"] == "Laden" and by["cargo_kind"]["basis"] == "inferred"
    assert s["destination"]["port"] == "Rotterdam" and 200 < s["destination"]["distance_nm"] < 330 and s["destination"]["eta_low"] < s["destination"]["eta_estimated"] < s["destination"]["eta_high"]


@pytest.mark.parametrize("odd", [dict(length=0, beam=0, draught=0), dict(type=0), dict(draught=25.5), dict(lat=None, lon=None, ts=0), dict(dest="FOR ORDERS"), dict(imo=0, length=110, beam=11, draught=3), dict(sog=None), dict(length=12, beam=3)])
def test_odd_ships_do_not_break_it(odd):
    add(244000041, **({"dest": "NLRTM"} | odd))
    assert len(voyage.summary(244000041)["facts"]) >= 4
    assert voyage.summary(1)["facts"] == []


def test_endpoints():
    from fastapi.testclient import TestClient

    import main
    from api.auth import current
    from fastapi import FastAPI
    from api.voyage import router
    assert TestClient(main.app).get("/api/voyage/244000050").status_code == 401
    app = FastAPI(); app.include_router(router); app.dependency_overrides[current] = lambda: {"username": "t", "role": "viewer"}
    c = TestClient(app); add(244000050, dest="NLRTM")
    assert c.get("/voyage/244000050").json()["ship"]["length"] == 250 and c.get("/voyage/999").status_code == 404
    assert c.get("/voyage/arrivals?port=NLRTM").json()["port"]["name"] == "Rotterdam" and c.get("/voyage/arrivals?port=Nowhereville").status_code == 404


# ---------------------------------------------------------------- statements that were once wrong
# Standard modern hulls, published deadweights (Maritime Optima, December 2026): Hanna, Behdokht, Morea, Skiron's class mate Charoit, a coaster.
@pytest.mark.parametrize("kind,L,B,dwt", [("tanker", 183, 32, 51308), ("bulk", 190, 32, 53565), ("bulk", 199, 32, 63280), ("tanker", 241, 42, 105852), ("general", 95, 13, 4228), ("gas", 205, 32, 44617)])
def test_standard_ships_are_not_underrated(kind, L, B, dwt):
    low, _, high = ships.hull(kind, L, B)["deadweight"]
    assert low < dwt < high


def test_an_empty_suezmax_has_a_range_not_a_ceiling():
    h = ships.hull("tanker", 273, 48, 9.2); low, high = ships.empty(h, 273)
    assert 6.5 < low < 9.2 < high and ships.load(h, 273, 9.2)["state"] == "ballast"


def test_a_jammed_track_does_not_add_miles():
    t = [(i * 600, 59.9, 25 + i * .03, 9, 90) for i in range(40)]
    bad = [p if i % 7 else (p[0], 55.0, 20.0, 9, 90) for i, p in enumerate(t, 1)]
    miles = lambda pts: sum(nm(a[1], a[2], b[1], b[2]) for a, b in zip(pts, pts[1:]))
    assert miles(bad) > 1000 and miles(voyage.sane(bad)) < 1.1 * miles(t) and voyage.sane(t) == t


def test_a_wind_farm_ship_carries_no_grain():
    assert ships.work_boat("ESVAGT NJORD", "DUDGEON WINDFARM", 84) and ships.work_boat("X", "HORNSEA WIND FARM", 90)
    assert not ships.work_boat("LADY HEDWIG", "RIGA", 95) and not ships.work_boat("OLYMPIC LION", "RIGA", 330)
