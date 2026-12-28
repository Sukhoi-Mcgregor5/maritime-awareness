"""News parsing, classification, places, ship names and outgoing webhooks. No network."""

import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import webhooks
from api import auth
from api import signals as api
from database import db
from detection import signals
from fleet import fleet
from ingestion import news
from ontology.models import Vessel
from ontology.places import locate, mentions, region

NOW = int(time.time())


@pytest.fixture(autouse=True)
def clean():
    for t in ("signals", "signal_ships", "webhooks", "webhook_log", "alerts"): db.write(f"DELETE FROM {t}")
    db.write("DELETE FROM kv WHERE k LIKE 'webhook_bytes%' OR k='signals_sources'")
    signals._state.clear()
    old = fleet.v, fleet.by_imo, fleet.listings
    fleet.v, fleet.by_imo, fleet.listings = {}, {}, {}
    yield
    fleet.v, fleet.by_imo, fleet.listings = old


def ship(mmsi, name, imo=0, type=2, lat=None, lon=None):
    v = fleet.v[mmsi] = Vessel(mmsi)
    v.name, v.imo, v.type, v.lat, v.lon = name, imo, type, lat, lon
    if imo: fleet.by_imo[imo] = mmsi
    return v


def row(title, text="", source="A", ts=NOW - 3600, url=None, **k):
    return {"ts": ts, "title": title, "url": url or "https://x.test/" + hashlib.md5((title + source).encode()).hexdigest(), "text": text, "source": source, **k}


# Real headlines, December 2026.
@pytest.mark.parametrize("title,kind,event", [
    ("Two Tankers Attacked Off Oman, UKMTO Says", "attack", True), ("Saudi Forces Hit Four More Tankers at Ras Isa", "attack", True),
    ("Two Seafarers Injured in Houthi Strike on Jizan", "attack", True), ("Three Oil Tankers Struck by Drones Near Basra Port", "attack", True),
    ("Second Nakilat LNG carrier struck in Strait of Hormuz", "attack", True), ("Korea Coast Guard Responds After Tankers Collide Off Southern Coast", "collision", True),
    ("South Korea Battles Oil Spill After Two Tankers Collide", "collision", True), 
    ("Four Intruders Board Bulk Carrier off Yemen, UKMTO Says", "piracy", True), ("Iran Announces \"New Phase\" As Four Tankers Burn in Hormuz", "fire", True),
    ("Removal of Diesel Cargo From Capsized Tanker Med Emre Completed", "casualty", False),
    ("Record ship attacks, net zero stalled - Maritime in Minutes December in Review", "attack", False), ("Skipper Pleads Guilty to Seaman's Manslaughter for NY Harbor Capsizing", "casualty", False),
    ("Sanctions now cover a fifth of global crude tanker capacity", "sanctions", True), ("UKMTO Weekly Piracy Report 24 – 30 January 2026", "piracy", False),
    ("Shearwater finds buyer for two idle seismic vessels", "other", False), ("Eldorado Drilling strikes deal for SFL semisub", "other", False),
    ("Attack Boat Arkansas Delivers to Navy, Amphib Harrisburg Completes Acceptance Trails", "other", False), ("Oil Prices Rise Amidst Increased Middle East Attacks", "other", False),
    ("Hutchison Ports YANTIAN Tops 17 Million TEU for the First Time", "other", False), ("Bulkers: Vessel Values Climb, Led by Capesize and Panamax Sectors", "other", False),
    ("Dockworkers strike closes Port of Montreal", "closure", True), ("Bulk carrier runs aground off Mauritius", "grounding", True), ("Baltic Sea data cable cut, ship detained", "seizure", True),
    ("Undersea cable damaged between Finland and Estonia", "cable", True), ("Ceasefire holds as ships return to the Red Sea", "other", False)])
def test_classify(title, kind, event):
    assert signals.classify(title) == (kind, event)


def test_classify_uses_the_text_carefully():
    assert signals.classify("Dominican Republic Says It Seized Diesel Fuel Headed For Cuba", "The Dominican Republic said it seized a shipment of diesel fuel heading to Cuba Saturday") == ("seizure", True)
    assert signals.classify("Container fires dominate safety forum meeting")[1] is False
    assert signals.classify("Shearwater finds buyer for two idle seismic vessels", "Shearwater has struck a deal to sell two cold-stacked vessels")[0] == "other"
    assert signals.classify("Cargo hold fire on the bulk carrier Altay while loading scrap metal")[0] == "fire"


@pytest.mark.parametrize("title,text,place", [
    ("Two Tankers Attacked Off Oman, UKMTO Says", "", "Oman"), ("ANDOC tanker attacked off Sohar", "", "Sohar"), ("Three crew missing in attack on VLCC, drone hits tanker off Basrah", "", "Basra"),
    ("Saudi operated tanker struck in attack off Djibouti", "", "Djibouti"), ("Dominican Republic Says It Seized Diesel Fuel Headed For Cuba", "", "Dominican Republic"),
    ("Ship attacks resume in Iraqi waters as crude exports recover", "", "Iraq"), ("Two Ships Catch Fire After Projectile Strikes in Strait of Hormuz", "", "Strait of Hormuz"),
    ("Saudi-Led Coalition Targets Four More Ships", "accused of smuggling supplies through the Red Sea port of Ras Isa.", "Ras Isa"),
    ("Gaslog LNG carrier among ships hit across the Gulf", "Vessels struck in and around Fujairah anchorage include Maersk boxship as strike also reported in Iraqi waters.", "Fujairah"),
    ("Shipowners Split Over Fuel Rules", "", None), ("Hull Breach Reported on Tanker", "", None), ("There Is Hope for a Nice Bar Mobile Deal", "", None), ("Singapore-based owner loses tanker", "", None),
    ("Hamburg Sud ship hit", "", None), ("Fire on ferry in Split", "", "Split"), ("Cargo hold fire", "Location: Hull, England.", "Hull"), ("Ferry hits pier at Port of Nice", "", "Nice"), ("Cuba-bound tanker seized", "", None),
    ("Bridge crew hurt off Newport", "", None)])
def test_places(title, text, place):
    p = locate(title, text)
    assert (p.name if p else None) == place


def test_place_quality():
    assert region(26.5, 56.5).startswith("Persian Gulf") and region(-60, -70) and region(0, -150) == "Pacific Ocean"
    assert locate("Collision off Sydney").lat < 0                       # the well-known one, not Nova Scotia
    assert [m[0].name for m in mentions("From Jeddah to Aden")] and not any(m[2] for m in mentions("sailed from Jeddah"))


def test_ship_names():
    known = {"MEDEMRE", "MAERSKYOSEMITE", "SILVER", "OCEAN", "VICTORIA", "HOPE", "ATTACKS"}
    n = lambda t, x="": [(s["name"], s["type"], s["imo"]) for s in signals.ships(t, x, known)]
    assert n("Removal of Diesel Cargo From Capsized Tanker Med Emre Completed") == [("Med Emre", 2, 0)]
    assert n("Greek operator fined", "sentenced for violations aboard tanker Symi after USCG found false oil record book") == [("Symi", 2, 0)]
    assert n("x", "loss of the fishing vessel Silver Cloud II (WK 80)") == [("Silver Cloud II", 4, 0)]
    assert n("x", "Collision between the bulk carrier Polesie and the general cargo ship Verity") == [("Polesie", 1, 0), ("Verity", 1, 0)]
    assert n("x", "zone put in place around the Maersk Yosemite after a release") == [("Maersk Yosemite", 0, 0)]
    assert n("x", "The tanker \"Hope\" (IMO 9074729) was hit") == [("Hope", 2, 9074729)]
    for t, x in (("Tanker Attacks Mount Off Iraq as Gulf Shipping Faces Onslaught", ""), ("Hope Rises as Ocean Victoria Rates Climb", ""), ("x", "the tanker Iran seized last week"), ("x", "a tanker off Oman and a vessel Monday"),
                 ("x", "platform Smart Ship Hub is on its way"), ("x", "there is hope for the ocean")): assert n(t, x) == []


def test_store_group_and_query():
    ship(1, "SYMI", 9074729, 2, 29.5, 48.9); ship(2, "SYMI", 0, 3)
    a = row("Two tankers struck off Basra by drones", "Drones hit the tanker Symi (IMO 9074729).", "A")
    b = row("Drones strike two tankers off Basra port", "", "B", NOW - 1800)
    c = row("Four tankers struck off Basra by drones", "", "C", NOW - 1700)
    assert signals.store([a, b, c, row("Freight rates ease", source="D")]) == 4 and signals.store([a, b]) == 0
    f = signals.feed(24)
    assert len(f) == 3 and sum(len(x.get("also", [])) for x in f) == 1
    near = signals.near(29.5, 48.9)
    assert len(near) == 2 and near[0]["ts"] >= near[1]["ts"] and {"id", "ts", "title", "url", "source", "kind", "lat", "lon", "place", "distance_nm"} <= near[0].keys() and near[0]["distance_nm"] < 20
    assert not signals.near(0, 0) and not signals.near(29.5, 48.9, 5)
    assert signals.about("SYMI", 9074729)[0]["match"] == "imo"
    assert not signals.about("SYMI", 9321483)                           # another IMO number is another ship
    assert signals.about("symi")[0]["match"] == "name" and signals.about("symi")[0]["same_name"] == 2
    assert not signals.named("SYMI", None, 3) and not signals.about("") and not signals.about("OTHER")
    for i in range(5): ship(10 + i, "SYMI", 0, 2)
    assert not signals.about("SYMI") and signals.about("SYMI", 9074729)      # a common name proves nothing
    assert len(signals.feed(24, only="map")) == 2 and all("extract" not in r for r in signals.feed(24, only="map"))


def test_regional_reports_are_not_near():
    signals.store([row("Two Tankers Attacked Off Oman")])
    assert not signals.near(23.8, 58.9) and signals.regional(23.8, 58.9)[0]["precision"] == "coast" and "distance_nm" not in signals.regional(23.8, 58.9)[0]


def test_retention_and_withdrawal():
    signals.store([row("Buoy missing", official=1, source="Danish Maritime Authority", kind_hint="navigation", lat=55.2, lon=11.2, ts=NOW - 200 * 86400), row("Old tanker fire off Oman", ts=NOW - 95 * 86400)])
    signals.purge()
    assert [r["title"] for r in db.read("SELECT title FROM signals")] == ["Buoy missing"]
    assert signals.near(55.2, 11.2) and signals.warnings() and not signals.feed(2160)       # in force, however old, but not news
    signals._withdraw("Danish Maritime Authority", {"https://x.test/other"})
    assert not signals.warnings()


def test_poll_backs_off(monkeypatch):
    def down(*_): raise RuntimeError("is unavailable")
    monkeypatch.setattr(news, "fetch", down)
    signals.poll("GDELT"); a = signals._state["GDELT"]["next"]; signals.poll("GDELT"); b = signals._state["GDELT"]["next"]
    assert b - NOW > a - NOW >= news.EVERY["GDELT"] and next(s for s in signals.sources() if s["name"] == "GDELT")["error"] == "is unavailable"
    for _ in range(9): signals.poll("GDELT")
    assert signals._state["GDELT"]["next"] <= time.time() + 43200
    monkeypatch.setattr(news, "fetch", lambda *_: None)
    signals.poll("GDELT")
    assert signals._state["GDELT"]["error"] == ""


RSS = """<?xml version="1.0"?><rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/"><channel><title>T</title><item><title><![CDATA[Fire &amp; smoke <b>aboard</b>]]></title><media:title>no</media:title>
<link>https://a.test/x?utm_source=rss&amp;id=2</link><description>&lt;p&gt;Hello&lt;script&gt;alert(1)&lt;/script&gt; there&lt;/p&gt;</description><pubDate>Fri, 25 Dec 2026 11:41:36 Z</pubDate></item>
<item><title>Bad link</title><link>javascript:alert(1)</link><pubDate>Fri, 25 Dec 2026 11:41:36 GMT</pubDate></item></channel></rss>"""


def test_feed_parsing_is_safe():
    r = news.parse_feed(RSS.encode(), "S")
    assert len(r) == 1 and r[0]["title"] == "Fire & smoke aboard" and r[0]["url"] == "https://a.test/x?id=2" and r[0]["text"] == "Hello there" and r[0]["ts"] == 1798198896
    for bad in ('<!DOCTYPE r [<!ENTITY a "x">]><rss><channel/></rss>', '<!DOCTYPE r SYSTEM "file:///etc/passwd"><rss/>'):
        for enc in ("utf-8", "utf-16"):
            with pytest.raises(ValueError): news.parse_feed(bad.encode(enc), "S")
    atom = '<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>A</title><updated>2026-12-10T09:59:45+01:00</updated><link rel="self" href="https://a.test/self"/><link rel="alternate" href="https://a.test/a"/></entry></feed>'
    assert news.parse_feed(atom.encode(), "S")[0] | {} == {"ts": 1796893185, "title": "A", "url": "https://a.test/a", "text": "", "source": "S"}


def test_official_sources():
    bw = json.dumps({"broadcast-warn": [{"msgYear": 2026, "msgNumber": 12, "navArea": "P", "subregion": "62", "text": "RED SEA.\nMISSILES. HAZARDOUS OPERATIONS IN 15-30.5N 041-12.0E.", "issueDate": "081653Z MAY 2026"}, {"text": None}, 3]})
    r = news.parse_broadcast(bw)
    assert len(r) == 1 and r[0]["title"].startswith("Pacific warning 12/2026: Red sea") and abs(r[0]["lat"] - 15.508) < .01 and r[0]["lon"] == 41.2
    day = time.strftime("%Y-%m-%d", time.gmtime(NOW - 86400))
    a = news.parse_asam(json.dumps({"asam": [{"reference": "2026-101", "date": day, "latitude": 12.5, "longitude": 43.2, "hostility": "Pirates", "victim": "Tanker", "description": "Armed persons boarded."}, {"reference": "2001-1", "date": "2001-01-01"}]}))
    assert len(a) == 1 and a[0]["kind_hint"] == "piracy"
    n = [{"mainType": "NW", "status": "PUBLISHED", "id": "ab-1", "publishDateFrom": 1791524368000, "descs": [{"title": "Denmark. Kattegat. Light unlit."}], "parts": [{"geometry": {"type": "FeatureCollection", "features": [{"geometry": {"type": "Point", "coordinates": [11.2, 55.2]}}]}}]},
         {"mainType": "NM", "type": "TEMPORARY_NOTICE", "status": "PUBLISHED"}, {}]
    d = news.parse_niord(json.dumps(n))
    assert len(d) == 1 and (d[0]["lat"], d[0]["lon"], d[0]["place"]) == (55.2, 11.2, "Kattegat")
    g = news.parse_gdelt(json.dumps({"articles": [{"title": "Tanker seized , crew held | Some Paper", "url": "https://b.test/1", "language": "English", "seendate": "20261225T101500Z", "domain": "b.test"}, {"title": "x", "language": "Turkish", "url": "https://c.test"}]}))
    assert len(g) == 1 and g[0]["title"] == "Tanker seized, crew held" and signals.analyse(g[0]) is None        # no place and no ship named


# ---------------------------------------------------------------- webhooks
@pytest.mark.parametrize("url", ["http://example.com/", "https://127.0.0.1/", "https://10.1.2.3/", "https://192.168.0.1/", "https://172.16.0.1/", "https://169.254.169.254/latest/meta-data", "https://100.64.0.1/", "https://0.0.0.0/", "https://224.0.0.1/",
    "https://[::1]/", "https://[::ffff:10.0.0.1]/", "https://[64:ff9b::a00:1]/", "https://[2002:a00:1::]/", "https://[fe80::1]/", "https://[fc00::1]/", "https://localhost/", "https://db.internal/", "https://2130706433/", "https://0x7f.0.0.1/", "https://127.1/",
    "https://u:p@example.com/", "https://example.com@10.0.0.1/", "https://example.com:22/", "https://example.com:99999/", "https://intranet/", "ftp://example.com", "https://", "", "https://exa mple.com/"])
def test_refused_addresses(url):
    with pytest.raises(webhooks.Refused): webhooks.check_url(url)


def test_resolution_is_checked_and_pinned(monkeypatch):
    answers = lambda *ips: monkeypatch.setattr(webhooks.socket, "getaddrinfo", lambda *a, **k: [(2, 1, 6, "", (i, 443)) for i in ips])
    assert webhooks.check_url("https://example.com/a?b=1") == ("example.com", 443, "/a?b=1")
    answers("93.184.216.34", "10.0.0.5")
    with pytest.raises(webhooks.Refused): webhooks.resolve("example.com", 443)
    answers("169.254.169.254")
    assert webhooks.post("https://example.com/", b"{}", {}) == (0, "That address points to a private or local network")
    answers("93.184.216.34")
    went = []
    def connect(addr, timeout): went.append(addr); raise OSError
    monkeypatch.setattr(webhooks.socket, "create_connection", connect)
    assert webhooks.post("https://example.com/", b"{}", {})[1] == "The connection failed" and went == [("93.184.216.34", 443)]


def alert(i, sev=2, type="dark", mmsi=1, mmsi2=None, title="Silent"):
    db.write("INSERT INTO alerts(id,ts,type,severity,mmsi,mmsi2,name,lat,lon,title,details,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", (i, NOW, type, sev, mmsi, mmsi2, "X", 1.0, 2.0, title, "{}", NOW))


def hook(**k):
    d = {"name": "h", "url": "https://example.com/abcdefghijk", "nonce": "n", "format": "json", "min_severity": 2, "types": "", "watch_only": 0, "enabled": 1, "origin": "https://m.test", "created_by": "a", "ts": NOW, "error": ""} | k
    return db.write(f"INSERT INTO webhooks({','.join(d)}) VALUES({','.join('?' * len(d))})", tuple(d.values()))


def test_only_new_matching_alerts_are_sent(monkeypatch):
    got = []
    monkeypatch.setattr(webhooks, "post", lambda url, body, h: got.append((json.loads(body), body, h)) or (200, ""))
    alert(1)
    s = webhooks.Sender(); s.start()
    a, b, c = hook(), hook(types="sts", min_severity=3), hook(watch_only=1)
    assert not s.collect(set())[a]["last_ok"] and not any(s.wait.values())          # nothing old
    alert(2); alert(3, sev=1); alert(4, sev=3, type="sts", mmsi=5, mmsi2=9)
    for h in s.collect({9}).values(): s.send(h, NOW)
    assert [[x["id"] for x in g[0]["alerts"]] for g in got] == [[2, 4], [4], [4]]
    d, body, h = got[0]
    key = webhooks.secret(db.read("SELECT * FROM webhooks WHERE id=?", (a,))[0])
    assert h["X-Maritime-Signature"] == "v1=" + hmac.new(key.encode(), h["X-Maritime-Timestamp"].encode() + b"." + body, hashlib.sha256).hexdigest()
    assert d["alerts"][0]["link"] == "https://m.test/#v=1"
    for x in s.collect({9}).values(): s.send(x, NOW)
    assert len(got) == 3 and webhooks.spent() > 3 * webhooks.OVERHEAD


def test_retry_then_switch_off(monkeypatch):
    monkeypatch.setattr(webhooks, "post", lambda *a: (500, "The receiver answered 500"))
    s = webhooks.Sender(); s.start(); i = hook(); alert(5)
    now, n = NOW, 0
    while (h := s.collect(set()).get(i)) and n < 50:
        s.send(h, now); s.send(h, now + 1); n += 1; now = s.next.get(i, now) + 1
    r = db.read("SELECT enabled,error FROM webhooks WHERE id=?", (i,))[0]
    assert n == len(webhooks.BACKOFF) + 1 and not r["enabled"] and r["error"].startswith("Switched off after 8 failed attempts")
    assert db.read("SELECT count(*) n FROM webhook_log")[0]["n"] == n


def test_monthly_allowance(monkeypatch):
    monkeypatch.setattr(webhooks, "post", lambda *a: pytest.fail("sent"))
    db.set("webhook_bytes:" + time.strftime("%Y-%m"), webhooks.MONTHLY)
    i = hook()
    assert "allowance" in webhooks.deliver(db.read("SELECT * FROM webhooks WHERE id=?", (i,))[0], [webhooks.EXAMPLE])[1]


def test_chat_formats_neutralise_broadcast_text():
    a = [{"severity_label": "High", "label": "AIS gap", "name": "<!channel> *X* @everyone", "title": "[a](http://evil)", "lat": 1.0, "lon": -2.0}] * 12
    s, d, t = (json.loads(webhooks.message(f, a)) for f in ("slack", "discord", "teams"))
    assert "<!channel>" not in s["text"] and "and 2 more" in s["text"] and d["allowed_mentions"] == {"parse": []} and "](http" not in d["content"] and len(d["content"]) < 2000
    assert t["attachments"][0]["content"]["type"] == "AdaptiveCard" and "](http" not in json.dumps(t)


@pytest.fixture
def client():
    app = FastAPI(); app.include_router(auth.router, prefix="/api"); app.include_router(api.router, prefix="/api")
    for n, r in (("sig-admin", "admin"), ("sig-view", "viewer")): db.write("INSERT OR REPLACE INTO users VALUES(?,?,?,?)", (n, r, auth.hash_password("correct horse 1"), NOW))
    def login(n):
        c = TestClient(app); assert c.post("/api/login", json={"username": n, "password": "correct horse 1"}).status_code == 200
        return c
    yield app, login
    db.write("DELETE FROM users WHERE name LIKE 'sig-%'"); db.write("DELETE FROM sessions WHERE user LIKE 'sig-%'")


def test_endpoints(client):
    app, login = client
    assert TestClient(app).get("/api/signals").status_code == 401
    v, a = login("sig-view"), login("sig-admin")
    ship(1, "SYMI", 9074729, 2, 29.5, 48.9)
    signals.store([row("Two tankers struck off Basra", "Drones hit the tanker Symi (IMO 9074729).")])
    assert v.get("/api/signals?hours=24").json()["items"][0]["ships"] == [{"name": "Symi", "imo": 9074729}]
    assert v.get("/api/signals/near?lat=29.6&lon=48.9").json()["items"] and v.get("/api/signals/near?lat=99&lon=0").status_code == 422 and v.get("/api/signals?kind=zzz").status_code == 422
    d = v.get("/api/signals/ship/1").json()
    assert len(d["named"]) == 1 and not d["near"] and v.get("/api/signals/ship/999").status_code == 404
    p = {"name": "Desk", "url": "https://hooks.example.com/T000/abcdefSECRET"}
    for m, u in (("GET", ""), ("POST", ""), ("PUT", "/1"), ("DELETE", "/1"), ("POST", "/1/test")): assert v.request(m, "/api/webhooks" + u, json=p).status_code == 403
    assert a.post("/api/webhooks", json=p | {"url": "https://10.0.0.1/"}).status_code == 422 and a.post("/api/webhooks", json=p | {"types": ["nope"]}).status_code == 422
    r = a.post("/api/webhooks", json=p).json(); i = r["id"]
    seen = a.get("/api/webhooks").text
    assert r["secret"].startswith("whsec_") and r["secret"] not in seen and "abcdefSECRET" not in seen and r["secret"][6:] not in json.dumps(db.read("SELECT * FROM webhooks"))
    assert "secret" not in a.put(f"/api/webhooks/{i}", json=p | {"url": "", "enabled": False}).json() and db.read("SELECT url FROM webhooks")[0]["url"] == p["url"]
    assert a.put(f"/api/webhooks/{i}", json=p | {"new_secret": True}).json()["secret"] != r["secret"]
    assert a.post(f"/api/webhooks/{i}/test").status_code == 409             # outgoing calls are off in tests
    assert a.delete(f"/api/webhooks/{i}").json()["ok"] and a.delete(f"/api/webhooks/{i}").status_code == 404
    assert {"webhook_added", "webhook_changed", "webhook_removed"} <= {x["action"] for x in db.read("SELECT action FROM audit WHERE user='sig-admin'")}


def test_jobs_stay_off_without_feeds(): assert api.jobs() == []
