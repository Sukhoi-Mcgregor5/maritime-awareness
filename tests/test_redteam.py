"""Hostile and broken input: feeds that send rubbish, bombs, floods, and values that would take a page away from everybody. No outside network."""

import asyncio
import gzip
import io
import json
import os
import socketserver
import sqlite3
import tempfile
import threading
import time
import tokenize
from collections import deque
from http.server import BaseHTTPRequestHandler
from pathlib import Path

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import httpx
import pytest
import websockets
from fastapi.testclient import TestClient

import main
import webhooks
from api import access, auth, data
from database import db
from detection import assess, links
from detection.engine import Engine
from fleet import Fleet, fleet
from ingestion import digitraffic, fetch, news, openwaters, ownership, reference, weather

NOW, ROOT = int(time.time()), Path(main.__file__).parent
PW = "a-long-password-1"


@pytest.fixture
def web():
    """A local server; tests put path -> (status, headers, body or a function that writes it) into the dictionary it returns."""
    pages = {}

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *a): pass
        def do_GET(self):
            code, head, body = pages[self.path.split("?")[0]]
            self.send_response(code)
            for k, v in head.items(): self.send_header(k, v)
            if not callable(body): self.send_header("Content-Length", str(len(body)))
            else: self.send_header("Connection", "close")
            self.end_headers()
            try: body(self.wfile) if callable(body) else self.wfile.write(body)
            except OSError: pass
            self.close_connection = True
    s = socketserver.ThreadingTCPServer(("127.0.0.1", 0), H); s.daemon_threads = True
    threading.Thread(target=s.serve_forever, daemon=True).start()
    pages["url"] = f"http://127.0.0.1:{s.server_address[1]}"
    yield pages
    s.shutdown(); s.server_close()


@pytest.fixture
def client():
    for t in ("users", "sessions"): db.write(f"DELETE FROM {t}")
    auth._fails.clear()
    db.write("INSERT INTO users VALUES('vic','viewer',?,1)", (auth.hash_password(PW),))
    c = TestClient(main.app, client=("203.0.113.9", 1), raise_server_exceptions=False)
    assert c.post("/api/login", json={"username": "vic", "password": PW}).status_code == 200
    yield c
    db.write("DELETE FROM users")


@pytest.fixture
def picture():
    f = Fleet(); f.engine = Engine(f); f.feed("t"); f.sources["t"].update(up=True, since=NOW - 9999, last=NOW)
    return f


def pos(**k): return {"kind": "pos", "mmsi": 250000001, "ts": NOW - 60, "name": "X", "klass": "A", "lat": 50.0, "lon": -20.0, "sog": 10.0, "cog": 90.0, "hdg": None, "nav": 0} | k
def static(**k): return {"kind": "static", "mmsi": 250000001, "ts": NOW - 60, "name": "X", "klass": "A", "imo": 0, "callsign": "", "type": 1, "length": 100, "beam": 20, "draught": 9, "dest": "", "eta": ""} | k


# ------------------------------------------------------------------ one bad ship must not break the map
@pytest.mark.parametrize("bad", [{"lat": float("nan")}, {"lat": 91}, {"lon": float("inf")}, {"lat": "50"}, {"sog": -5}, {"sog": 1e9}, {"sog": float("nan")}, {"hdg": -1}, {"hdg": 1e6}, {"cog": -400}, {"nav": "x"},
                                 {"mmsi": 2**40}, {"mmsi": "250000001"}, {"ts": -5}, {"ts": 1.5}, {"name": None}, {"name": ["x"]}])
def test_impossible_positions(picture, bad):
    async def go():
        picture.on_message(pos(mmsi=250000002)); picture.on_message(pos(**bad)); picture.on_message(pos(**bad) | {"ts": NOW} if "ts" not in bad else pos())
    asyncio.run(go())
    assert picture.snapshot((-90, -180, 90, 180))[4:8] >= b"\x01\0\0\0"
    rows, _ = picture._drain()
    json.dumps([data.brief(v) for v in picture.v.values()], allow_nan=False)
    picture._store(rows, [])


@pytest.mark.parametrize("bad", [{"imo": 2**70}, {"imo": "9074729"}, {"type": 99}, {"type": -1}, {"length": "300"}, {"length": float("nan")}, {"draught": 1e300}, {"name": "A" * 10**6}, {"dest": {"a": 1}}, {"callsign": 7}, {"eta": 5}])
def test_impossible_particulars(picture, bad):
    async def go(): picture.on_message(static(**bad)); picture.on_message(pos(ts=NOW))
    asyncio.run(go())
    v = picture.v[250000001]
    assert len(v.name) <= 40 and data.brief(v)["type"]
    picture.sweep = picture.engine.sweep_gaps(NOW + 9000), picture.engine.sweep_pairs(NOW), picture._store(*picture._drain())


def test_false_identities_are_capped(picture, monkeypatch):
    monkeypatch.setattr("fleet.MOST", 50)
    async def go(): [picture.on_message(pos(mmsi=250000000 + i)) for i in range(200)]
    asyncio.run(go())
    assert len(picture.v) == 50


def test_unreadable_stream_reports_are_skipped(monkeypatch):
    """The network repeats its state in every sweep, so one report we choke on must not end the connection each time."""
    good = lambda m: json.dumps({"type": "event", "msg_type": "PositionReport", "mmsi": m, "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "source": "x:1", "message": {"Latitude": 50.0, "Longitude": 1.0, "Sog": 5.0, "Cog": 1.0, "TrueHeading": 5}})
    got, state, seen = [], [], []

    async def serve(ws):
        seen.append(1)
        await ws.recv()
        for m in ("[", "7", "null", '{"type":"event"}', good(250000001).replace("50.0", '"x"'), good(250000001).replace('"x:1"', "5"), good(250000002)): await ws.send(m)
        await ws.wait_closed()

    async def go():
        async with websockets.serve(serve, "127.0.0.1", 0) as s:
            monkeypatch.setattr(openwaters, "STREAM", f"ws://127.0.0.1:{s.sockets[0].getsockname()[1]}"); monkeypatch.setitem(openwaters._held, "until", 0)
            t = asyncio.create_task(openwaters.stream([(1, 1, 2, 2)], list, lambda r: got.append(r["mmsi"]), lambda *a: state.append(a)))
            await asyncio.sleep(1.5); t.cancel()
    asyncio.run(go())
    assert got == [250000002] and len(seen) == 1 and all(up for up, _ in state)


def test_stream_respects_a_refusal(monkeypatch):
    """Connecting again while told to wait only lengthens the penalty."""
    tries, state = [], []

    async def refuse(c, r):
        tries.append(1); x = c.respond(429, "wait"); x.headers["Retry-After"] = "600"; return x

    async def go():
        async with websockets.serve(lambda ws: None, "127.0.0.1", 0, process_request=refuse) as s:
            monkeypatch.setattr(openwaters, "STREAM", f"ws://127.0.0.1:{s.sockets[0].getsockname()[1]}"); monkeypatch.setitem(openwaters._held, "until", 0)
            real, naps = asyncio.sleep, []
            async def nap(s): naps.append(s); await real(0 if s < 100 else 30)
            monkeypatch.setattr(openwaters.asyncio, "sleep", nap)
            t = asyncio.create_task(openwaters.stream([(1, 1, 2, 2)], list, lambda r: None, lambda *a: state.append(a)))
            await real(1); t.cancel()
            return naps
    naps = asyncio.run(go())
    assert len(tries) == 1 and max(naps) > 590 and "wait" in state[-1][1]


def test_finnish_records_that_cannot_be_read_are_left_out(web, monkeypatch):
    p = lambda m, **k: {"geometry": {"coordinates": [20.0, 59.0]}, "properties": {"mmsi": m, "timestampExternal": NOW * 1000, "sog": 5, "cog": 5, "heading": 5, "navStat": 0} | k}
    web["/vessels"] = 200, {}, json.dumps([{"mmsi": 230000001}, None, 5, {"mmsi": 230000002, "timestamp": NOW * 1000, "eta": "x"}, {"mmsi": 230000003, "timestamp": NOW * 1000}]).encode()
    web["/locations"] = 200, {}, json.dumps({"features": [p(230000001), {}, None, p(230000002, sog=None), p(230000003, timestampExternal=10**15)]}).encode()
    monkeypatch.setattr(digitraffic, "BASE", web["url"])
    got, state = [], []

    async def go():
        t = asyncio.create_task(digitraffic.poll(got.append, lambda *a: state.append(a))); await asyncio.sleep(1); t.cancel()
    asyncio.run(go())
    assert [(m["kind"], m["mmsi"]) for m in got] == [("static", 230000003), ("pos", 230000001), ("pos", 230000003)] and state == [(True, "")]


# ------------------------------------------------------------------ bombs and very slow answers
def bomb(mb): b = io.BytesIO(); g = gzip.GzipFile(fileobj=b, mode="wb"); [g.write(b"\0" * 2**20) for _ in range(mb)]; g.close(); return b.getvalue()


def test_a_small_file_that_unpacks_to_a_gigabyte(web):
    web["/b"] = 200, {"Content-Encoding": "gzip"}, bomb(300)
    with pytest.raises(fetch.TooMuch): fetch.get(web["url"] + "/b", limit=1 << 20)
    web["/ok"] = 200, {"Content-Encoding": "gzip"}, gzip.compress(b"a" * 700000) + gzip.compress(b"b")
    assert fetch.get(web["url"] + "/ok").content == b"a" * 700000 + b"b"
    web["/cut"] = 200, {"Content-Encoding": "gzip"}, b"\x1f\x8b\x08nonsense that is not gzip"
    with pytest.raises(fetch.TooMuch): fetch.get(web["url"] + "/cut")


def test_an_endless_answer_and_a_trickle(web):
    def forever(w):
        while True: w.write(b"x" * 65536)

    def drip(w):
        while True: w.write(b"x"); w.flush(); time.sleep(.05)
    web["/big"], web["/slow"] = (200, {}, forever), (200, {}, drip)
    with pytest.raises(fetch.TooMuch): fetch.get(web["url"] + "/big")
    t = time.time()
    with pytest.raises(fetch.TooMuch): fetch.get(web["url"] + "/slow", seconds=1)
    assert time.time() - t < 3


@pytest.mark.parametrize("path", ["/big", "/html", "/deep", "/type"])
def test_every_client_survives_rubbish(web, monkeypatch, path):
    def forever(w):
        while True: w.write(b"[" * 65536)
    web |= {"/big": (200, {}, forever), "/html": (200, {}, b"<html>Sign in to the hotel wifi"), "/deep": (200, {}, b"[" * 200000), "/type": (200, {}, b'"text"')}
    url = web["url"] + path
    for s in news.SOURCES:
        monkeypatch.setitem(news.SOURCES, s, url)
        try: assert not news.fetch(s, {})
        except RuntimeError as e: assert len(str(e)) < 100
    monkeypatch.setattr(reference, "HAZARDS_URL", url); monkeypatch.setattr(reference, "SANCTIONS_URL", url); monkeypatch.setattr(ownership, "WIKI", url); monkeypatch.setattr(ownership, "URL", url + "?{}")
    with pytest.raises(Exception): asyncio.run(reference.fetch_hazards())
    if path != "/big":
        try: assert asyncio.run(reference.fetch_listings()) == []
        except Exception: pass
    ownership._next["t"] = 0
    with pytest.raises(Exception): ownership.wikidata(9074729, "test")
    old = db.read("SELECT count(*) n FROM link_nodes")
    if path != "/big":
        with pytest.raises(Exception): links.refresh(["us_ofac_sdn"], duty=1)
        assert db.read("SELECT count(*) n FROM link_nodes") == old and not Path(db.path).with_name("links.tmp.db").exists()


def test_lookup_answers_do_not_pile_up_in_memory(monkeypatch):
    """Three hundred long tracks, kept as they came, would take several hundred megabytes."""
    monkeypatch.setattr(openwaters, "_http", httpx.Client(base_url="https://x", transport=httpx.MockTransport(lambda q: httpx.Response(200, stream=httpx.ByteStream(b'{"a":"' + b"x" * 100000 + b'"}')))))
    monkeypatch.setattr(openwaters, "_calls", {k: deque() for k in openwaters._calls}); monkeypatch.setattr(openwaters, "_LIMIT", {"area": 999, "track": 999, "any": 999}); monkeypatch.setitem(openwaters._held, "until", 0)
    openwaters._cache.clear()
    for i in range(100): openwaters._get(f"/{i}", {})
    assert sum(c[2] for c in openwaters._cache.values()) <= openwaters.CACHE and 10 < len(openwaters._cache) < 25
    openwaters._cache.clear()


def test_patterns_stay_fast_on_hostile_text():
    """The regular expression engine holds the interpreter: seconds there are seconds in which nothing else runs."""
    t = time.thread_time()
    for s in ("<script " * 400000, "<" * 10**6, "<a " * 10**6, "&lt;" * 10**6, " " * 10**6): news.clean(s)
    for s in (" " * 10**6, " ," * 10**6, "a | " * 10**6): news.parse_gdelt(json.dumps({"articles": [{"title": s, "url": "https://a.test/", "language": "English", "seendate": "20261201T000000Z"}]}))
    assert time.thread_time() - t < 3


def test_hazards_and_listings_keep_only_what_can_be_shown():
    f = lambda c, **p: {"geometry": {"type": "Point", "coordinates": c}, "properties": {"eventtype": "TC", "alertlevel": "Red", "name": "x" * 999} | p}
    out = reference.parse_hazards({"features": [None, {}, f(None), f(["a", 1]), f([float("nan"), 1]), f([1, 999]), f([10, 20]), f([1, 2], eventtype=[])]})
    assert [(h["lat"], h["lon"], len(h["name"])) for h in out] == [(20, 10, 120)]
    head = "type,caption,imo,risk,flag,mmsi,id,url,datasets,aliases\n"
    r = reference.parse_listings(head + "VESSEL,A,IMO²²²²²²²,sanction,ru," + "9" * 40 + ",a,javascript:alert(1),x,\n")[0]
    assert r[2] == r[3] == 0 and r[7] == ""


# ------------------------------------------------------------------ what one visitor can do to the others
def test_numbers_no_ship_can_have(client):
    for p in ("links", "voyage", "signals/ship", "space", "assess"): assert client.get(f"/api/{p}/{2**70}").status_code in (404, 422), p
    for q in ("²²", "9" * 60, "IMO²", "\0a", "%_"): assert client.get("/api/links/search", params={"q": q}).status_code == 200 and client.get("/api/search", params={"q": q}).status_code == 200


def test_search_text_is_not_a_pattern(client):
    db.write("DELETE FROM alerts"); db.write("INSERT INTO alerts(ts,type,severity,mmsi,name,title,details) VALUES(?,'dark',2,250000001,'Alfa','100% sure','{}')", (NOW,))
    n = lambda q: client.get("/api/alerts", params={"q": q}).json()["total"]
    assert [n("alf"), n("_l"), n("%"), n("0% s"), n("%a%"), n("25000")] == [1, 0, 1, 1, 0, 1]


def test_answers_are_complete_and_packed(client):
    a = client.get("/api/layers/areas"); b = client.get("/api/layers/areas", headers={"Accept-Encoding": "identity"})
    assert a.headers["content-encoding"] == "gzip" and "content-encoding" not in b.headers and a.json() == b.json() and len(a.json()) == len(data.AREAS)
    assert client.post("/api/logout").status_code == 200


def call(app, path, body=b"", headers=(), ip="198.51.100.1", hang=False):
    """One request straight to the ASGI app, as (status, seconds)."""
    async def go():
        got, t, sent = {}, time.time(), False

        async def receive():
            nonlocal sent
            if hang or sent: await asyncio.sleep(3600)
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(m):
            if m["type"] == "http.response.start": got["status"] = m["status"]
        await app({"type": "http", "method": "POST" if body or hang else "GET", "path": path, "raw_path": path.encode(), "query_string": b"", "headers": list(headers), "client": (ip, 1), "scheme": "http", "server": ("x", 80), "http_version": "1.1", "root_path": ""}, receive, send)
        return got["status"], time.time() - t
    return go()


def test_large_bodies_together_are_bounded():
    """Bodies are read before the sign-in check, so strangers could hold a megabyte with every connection."""
    async def go():
        edge, big = main.Edge(main.app), [(b"content-length", b"1000000"), (b"content-type", b"application/json")]
        held = [asyncio.create_task(call(edge, "/api/login", hang=True, headers=big, ip=f"198.51.100.{i}")) for i in range(30)]
        await asyncio.sleep(.2)
        assert edge.held <= main.HELD and sum(t.done() and t.result()[0] == 503 for t in held) == 30 - main.HELD // 1000000
        assert (await call(edge, "/healthz"))[0] in (200, 503)
        small = await call(edge, "/api/login", b"{}", [(b"content-type", b"application/json"), (b"content-length", b"2")])
        for t in held: t.cancel()
        await asyncio.gather(*held, return_exceptions=True)
        return small[0], edge.held, dict(edge.open)
    assert asyncio.run(go()) == (422, 0, {})


def test_hard_work_queues_and_leaves_threads_free():
    """Sixteen replays at once used to take every thread, and the health check with them."""
    busy = {"now": 0, "most": 0}

    async def app(scope, receive, send):
        if scope["path"] == "/api/replay":
            busy["now"] += 1; busy["most"] = max(busy["most"], busy["now"]); await asyncio.sleep(.05); busy["now"] -= 1
        await send({"type": "http.response.start", "status": 200, "headers": []}); await send({"type": "http.response.body", "body": b""})

    async def go():
        edge = main.Edge(app)
        many = [asyncio.create_task(call(edge, "/api/replay", ip=f"198.51.100.{i // 5}")) for i in range(25)]
        await asyncio.sleep(.01)
        quick = await call(edge, "/api/pulse")
        return quick, [r[0] for r in await asyncio.gather(*many)], edge
    quick, codes, edge = asyncio.run(go())
    full = main.Edge(app); full.open["198.51.100.1"] = main.EACH
    assert asyncio.run(call(full, "/api/pulse"))[0] == 429 and asyncio.run(call(full, "/healthz"))[0] == 200         # a refusal there would restart the app
    assert quick[0] == 200 and quick[1] < .04 and busy["most"] == 1 and codes.count(200) == 15 and codes.count(429) == 10 and not edge.open and not edge.heavy.locked()


def test_health_check_needs_no_thread_and_does_not_blame_us_for_an_outage(monkeypatch):
    assert asyncio.iscoroutinefunction(main.healthz)
    monkeypatch.setattr(fleet, "started", NOW - 9999)
    monkeypatch.setattr(fleet, "sources", {"a": {"up": False, "last": NOW - 9999}}); assert asyncio.run(main.healthz()).status_code == 200
    monkeypatch.setattr(fleet, "sources", {"a": {"up": True, "last": NOW - 9999}}); assert asyncio.run(main.healthz()).status_code == 503
    monkeypatch.setattr(fleet, "sources", {"a": {"up": True, "last": NOW}, "b": {"up": False, "last": 0}}); assert asyncio.run(main.healthz()).status_code == 200


# ------------------------------------------------------------------ files and secrets
def test_a_key_file_cut_short_is_not_used():
    p = Path(db.path).parent / "webhook.key"
    good = webhooks._key(); assert webhooks._key() == good and p.stat().st_mode & 0o77 == 0
    p.write_bytes(b"")
    k = webhooks._key(); assert len(k) == 32 and k != good and webhooks._key() == k


@pytest.mark.parametrize("ip", ["127.0.0.1", "10.0.0.1", "169.254.169.254", "100.64.0.1", "0.0.0.0", "192.0.0.1", "198.18.0.1", "224.0.0.1", "255.255.255.255", "::1", "::", "::ffff:127.0.0.1", "::127.0.0.1", "64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe",
                                "64:ff9b:1::1", "2002:7f00:1::", "2001:0:7f00:1::", "fe80::1", "fe80::1%en0", "fc00::1", "fd00:ec2::254", "ff02::1", "2001:db8::1", "2001:0:c633:6464:0:0:80ff:fffe"])
def test_inside_addresses_in_every_spelling(ip): assert not webhooks.public(ip)


def test_the_server_runs_python_311():
    """The server has 3.11, where an f-string may not repeat its own quote or hold a backslash inside the braces. Newer versions accept both, so nothing else here would notice."""
    if not hasattr(tokenize, "FSTRING_START"): return           # 3.11 itself: importing the modules was the test
    bad = []
    for p in ROOT.rglob("*.py"):
        if any(x in p.parts for x in (".venv", "venv", "var")): continue
        stack = []
        for t in tokenize.generate_tokens(io.StringIO(p.read_text()).readline):
            if stack and (t.type in (tokenize.STRING, tokenize.FSTRING_START) and t.string.lstrip("rRbBfFuU")[:1] in {q for q in stack if len(q) == 1} or t.type == tokenize.STRING and "\\" in t.string):
                bad.append(f"{p.relative_to(ROOT)}:{t.start[0]}: {t.line.strip()[:120]}")
            if t.type == tokenize.FSTRING_START: stack.append(t.string.lstrip("rRbBfFuU"))
            elif t.type == tokenize.FSTRING_END: stack.pop()
    assert not bad, "\n".join(bad)


# ------------------------------------------------------------------ slow services must not spread
def test_slow_weather_does_not_stop_other_assessments():
    """Requests go on in their threads after we stop waiting. Three slow ships used to leave no thread for anybody's own database."""
    free = threading.Event()
    for _ in range(3): assess.isolated({"weather": lambda: free.wait(5), "voyage": lambda: free.wait(5)}, .01)
    try: assert assess.isolated({"track": lambda: 1, "links": lambda: 2}, 1) == ({"track": 1, "links": 2}, {})
    finally: free.set()


def test_weather_is_left_alone_for_a_while_after_a_failure(monkeypatch):
    n = []
    def down(q): n.append(1); raise httpx.ConnectTimeout("slow")
    monkeypatch.setattr(weather.settings, "lookups", True); monkeypatch.setattr(weather, "_http", httpx.Client(transport=httpx.MockTransport(down)))
    weather._cache.clear(); weather._down.clear()
    for i in range(10): assert weather.series(i, i) == []
    assert len(n) == 2                  # one for each of the two services
    weather._down.clear()


def test_reading_works_while_nothing_can_be_saved(client, monkeypatch):
    """On a full disk the access log cannot be extended, which must not lock out everyone who is signed in."""
    real = db.write
    def full(sql, *a, **k):
        if "access" in sql: raise sqlite3.OperationalError("database or disk is full")
        return real(sql, *a, **k)
    monkeypatch.setattr(db, "write", full)
    access._open.clear(); assert client.get("/api/pulse").status_code == 200              # the visit is known, its end cannot be saved
    real("DELETE FROM access"); access._open.clear(); assert client.get("/api/pulse").status_code == 200      # a new visit cannot be recorded


def test_preparation_is_tried_again(monkeypatch):
    f, n, real = Fleet(), [], asyncio.sleep
    e = f.engine = Engine(f)
    async def prepare(): n.append(1); raise sqlite3.OperationalError("database is locked")
    async def nap(s): await real(0)
    monkeypatch.setattr(e, "prepare", prepare); monkeypatch.setattr("detection.engine.asyncio.sleep", nap)

    async def go(): t = asyncio.create_task(e.run()); await real(.3); t.cancel()
    asyncio.run(go())
    assert len(n) == 3
