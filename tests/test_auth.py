"""Sign-in, sessions, roles and the access log under attack. Run: python -m pytest tests/test_auth.py"""

import asyncio
import os
import re
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import pytest
from fastapi.routing import iter_route_contexts
from fastapi.testclient import TestClient

import main
import notify
from api import access, auth
from database import db

PW = "a-long-password-1"
OPEN = {("POST", "/api/login"), ("POST", "/api/logout"), ("GET", "/healthz"), ("GET", "/"), ("GET", "/report"), ("GET", "/cables.json")}      # no sign-in
ADMIN = {("GET", "/api/users"), ("POST", "/api/users"), ("DELETE", "/api/users/{name}"), ("POST", "/api/users/{name}/signout"), ("GET", "/api/access"),
         ("GET", "/api/access.csv"), ("POST", "/api/access/test"), ("GET", "/api/system"), ("GET", "/api/audit"),
         ("GET", "/api/webhooks"), ("POST", "/api/webhooks"), ("PUT", "/api/webhooks/{i}"), ("DELETE", "/api/webhooks/{i}"), ("POST", "/api/webhooks/{i}/test")}
VIEWER_WRITES = set()      # state-changing routes a viewer may call; think twice before adding one


@pytest.fixture(autouse=True)
def people(monkeypatch):
    sent = []
    monkeypatch.setattr(notify, "send", sent.append)
    for t in ("users", "sessions", "access"): db.write(f"DELETE FROM {t}")
    access._told.clear(); access._refused.clear(); access._open.clear(); auth._fails.clear()
    h = auth.hash_password(PW)
    for i, (n, r) in enumerate((("owner", "admin"), ("second", "admin"), ("ana", "analyst"), ("vic", "viewer"))): db.write("INSERT INTO users VALUES(?,?,?,?)", (n, r, h, 1000 + i))
    yield sent
    db.write("DELETE FROM users"); auth._fails.clear()


def browser(ip="203.0.113.1"): return TestClient(main.app, client=(ip, 1), raise_server_exceptions=False)      # no lifespan: endpoints only


def login(c, name="owner", pw=PW): return c.post("/api/login", json={"username": name, "password": pw}).status_code


def signed(name, ip="203.0.113.1"):
    c = browser(ip); assert login(c, name) == 200
    return c


def asks(dep): return max([auth.ROLES[getattr(dep.call, "role", "viewer")] if dep.call else 0, *map(asks, dep.dependencies)])


def routes(): return {(m, r.path): asks(r.dependant) for r in iter_route_contexts(main.app.routes) if getattr(r, "methods", None) for m in r.methods if m != "HEAD"}


def call(c, method, path): return c.request(method, re.sub(r"{.*?}", "0", path), json={} if method != "GET" else None).status_code


# ---- roles
def test_every_route_enforces_its_role():
    """Covers routes added later: a new one must need a sign-in, and an analyst if it changes anything, or be listed above."""
    found, wrong = routes(), []
    assert len(found) > 40 and OPEN | ADMIN | VIEWER_WRITES <= set(found), "a listed route has gone, or routes are not being found"
    who = {"anonymous": browser(), "viewer": signed("vic"), "analyst": signed("ana"), "admin": signed("owner")}
    for r, asked in sorted(found.items()):
        if r in OPEN: continue
        least = "admin" if r in ADMIN else "analyst" if r[0] != "GET" and r not in VIEWER_WRITES else "viewer"
        if asked != auth.ROLES[least]: wrong.append((*r, "asks for", [*auth.ROLES][asked], f"expected {least}"))
        for role, c in who.items():
            want = 401 if role == "anonymous" else 403 if auth.ROLES[role] < auth.ROLES[least] else None
            if want is None and r[0] != "GET": continue          # an allowed write would take effect; checked above instead
            got = call(c, *r)
            if got != want if want else got in (401, 403): wrong.append((*r, role, got, f"expected {want or 'access'}"))
    assert not wrong, wrong


def test_allowed_writes_are_not_refused():
    a = signed("ana")
    assert a.post("/api/zones", json={}).status_code == 422 and a.post("/api/vessels/0/notes", json={}).status_code == 422
    assert signed("owner").post("/api/users", json={}).status_code == 422


def test_role_is_read_on_every_request():
    c = signed("second"); assert c.get("/api/users").status_code == 200
    db.write("UPDATE users SET role='viewer' WHERE name='second'"); assert c.get("/api/users").status_code == 403


# ---- guessing
def test_address_is_limited_but_others_are_not():
    c = browser(); assert [login(c, pw="x") for _ in range(9)] == [401] * 8 + [429]
    assert login(c) == 429 and login(browser("198.51.100.7")) == 200


def test_parallel_guesses_do_not_beat_the_limit():
    with ThreadPoolExecutor(20) as ex: r = list(ex.map(lambda _: login(browser(), pw="x"), range(40)))
    assert r.count(401) <= 8 and set(r) <= {401, 429, 503}


def test_ipv6_block_counts_as_one_guesser():
    assert [login(browser(f"2001:db8::{i:x}"), pw="x") for i in range(1, 10)] == [401] * 8 + [429]
    assert login(browser("2001:db8:0:1::1"), pw="x") == 401
    assert login(browser("::ffff:198.51.100.1"), pw="x") == login(browser("::ffff:198.51.100.2"), pw="x") == 401
    assert "198.51.100.1" in auth._fails


def test_many_addresses_do_not_reset_the_table():
    c = browser(); [login(c, pw="x") for _ in range(8)]
    for i in range(6000): auth._reserve(f"10.{i >> 8}.{i & 255}.1", time.time())
    assert login(c, pw="x") == 429
    for i in range(20001): auth._reserve(f"x{i}", time.time())
    assert len(auth._fails) <= 20001


def test_daily_limit(monkeypatch):
    t = time.time(); got = []
    for i in range(5):
        monkeypatch.setattr(auth.time, "time", lambda: t + i * 901); c = browser(); got += [login(c, pw="x") for _ in range(8)]
    assert got.count(401) == auth.DAILY


def test_success_does_not_reset_the_count():
    c = browser()
    for _ in range(4): login(c, "owner", "x"); login(c, "owner", "x"); assert login(c, "vic") == 200      # with an account of their own
    assert login(browser(), "owner", "x") == 429


def test_attacker_cannot_lock_the_owner_out():
    mine = signed("owner"); mine.post("/api/logout")
    [login(browser(), pw="x") for _ in range(9)]                                      # same address as the owner, say the same office
    for i in range(60): login(browser(f"198.51.100.{i}"), pw="x")                     # and a botnet
    assert login(browser()) == 429 and login(mine) == 200                             # a browser that signed in before
    assert login(browser("192.0.2.1")) == 200                                         # a new one elsewhere


def test_known_browser_mark_is_bound_to_account_and_password():
    c = signed("vic"); mark = c.cookies[auth.DEVICE]
    [login(browser(), pw="x") for _ in range(8)]
    assert login(c, "owner") == 429 and login(c, "vic") == 200
    db.write("UPDATE users SET hash=? WHERE name='vic'", (auth.hash_password(PW),))
    x = browser(); x.cookies.set(auth.DEVICE, mark); assert login(x, "vic") == 429
    assert [login(signed_once, pw="x") for signed_once in [signed("owner", "192.0.2.9")] for _ in range(9)] == [401] * 8 + [429]      # still limited


def test_flood_is_bounded_and_known_browsers_keep_a_lane(monkeypatch):
    mine, real, peak, now, gate = signed("owner"), auth.check_password, [0], [0], threading.Lock()
    def slow(pw, h):
        with gate: now[0] += 1; peak[0] = max(peak[0], now[0])
        time.sleep(.15)
        with gate: now[0] -= 1
        return real(pw, h)
    monkeypatch.setattr(auth, "check_password", slow)
    with ThreadPoolExecutor(31) as ex:
        f = [ex.submit(login, browser(f"198.51.100.{i}"), "owner", "x") for i in range(30)]
        time.sleep(.1); assert login(mine) == 200
        r = [x.result() for x in f]
    assert peak[0] <= 3 and 503 in r and set(r) == {401, 503} and auth._busy == {False: 0, True: 0}
    assert sum(len(q) for q in auth._fails.values()) == r.count(401)                  # being turned away is not a wrong guess


def test_no_username_enumeration(people):
    a, b = (browser().post("/api/login", json={"username": n, "password": "x"}) for n in ("owner", "nobody"))
    assert (a.status_code, a.text, sorted(a.headers)) == (b.status_code, b.text, sorted(b.headers))


@pytest.mark.parametrize("name", ["owner\0", "оwner", "own\u200ber", "owner'--", "%", "\n", "=1+1", "ＯＷＮＥＲ"])
def test_odd_usernames_are_strangers(name): assert login(browser(), name) == 401


# ---- sessions
def test_session_is_new_each_time_and_the_old_one_ends():
    c = browser(); c.cookies.set(auth.COOKIE, "chosen-by-attacker"); assert login(c) == 200
    first = [x for x in c.cookies.jar if x.name == auth.COOKIE and x.value != "chosen-by-attacker"][0].value
    assert first and not db.read("SELECT 1 FROM sessions WHERE token IN (?,?)", (first, auth._digest("chosen-by-attacker")))      # only a hash is stored
    d = signed("owner"); old = d.cookies[auth.COOKIE]; login(d)
    x = browser(); x.cookies.set(auth.COOKIE, old); assert x.get("/api/me").status_code == 401


def test_expiry_logout_removal_and_signout():
    c = signed("vic"); db.write("UPDATE sessions SET expires=1"); assert c.get("/api/me").status_code == 401
    c = signed("vic"); old = c.cookies[auth.COOKIE]; c.post("/api/logout")
    x = browser(); x.cookies.set(auth.COOKIE, old); assert x.get("/api/me").status_code == 401
    o, c, d = signed("owner"), signed("vic"), signed("ana")
    assert o.post("/api/users/vic/signout").status_code == 200 and c.get("/api/me").status_code == 401
    assert o.delete("/api/users/ana").status_code == 200 and d.get("/api/me").status_code == 401
    assert o.delete("/api/users/ana").status_code == o.post("/api/users/ana/signout").status_code == 404


def test_removed_during_sign_in_gets_no_session(monkeypatch):
    real = auth.check_password
    monkeypatch.setattr(auth, "check_password", lambda pw, h: (real(pw, h), db.write("DELETE FROM users WHERE name='vic'"))[0])
    login(browser(), "vic"); assert not db.read("SELECT 1 FROM sessions WHERE user='vic'")


def test_admin_cannot_take_over_an_older_admin(people):
    a, b = signed("owner"), signed("second")
    assert b.delete("/api/users/owner").status_code == b.post("/api/users/owner/signout").status_code == 403
    assert b.post("/api/users", json={"name": "owner", "role": "admin", "password": "taken-over-now"}).status_code == 409
    assert a.delete("/api/users/owner").status_code == 400 and a.get("/api/me").status_code == 200
    assert a.delete("/api/users/second").status_code == 200 and b.get("/api/me").status_code == 401
    assert a.post("/api/users", json={"name": "new", "role": "admin", "password": "0123456789"}).status_code == 200
    assert "owner added the account new (admin)" in people[-1] and any("removed the account second" in m for m in people)


# ---- requests from other sites
@pytest.mark.parametrize("origin", ["https://evil.sslip.io", "null", "http://testserver.evil.example", "http://testserver:81"])
def test_forged_requests_are_refused(origin):
    c, h = signed("owner"), {"origin": origin}
    for p in ("/api/users/vic/signout", "/api/logout", "/api/access/test"): assert c.post(p, headers=h).status_code == 403, p
    assert c.post("/api/login", json={"username": "vic", "password": PW}, headers=h).status_code == 403
    assert c.get("/api/me").status_code == 200 and c.post("/api/users/vic/signout", headers={"origin": "http://testserver"}).status_code == 200


def test_login_needs_a_json_content_type():
    r = browser().post("/api/login", content='{"username":"owner","password":"%s"}' % PW, headers={"content-type": "text/plain"})
    assert r.status_code == 422 and "set-cookie" not in r.headers


def test_cookies_and_headers():
    c = browser(); r = c.post("/api/login", json={"username": "owner", "password": PW})
    for k in r.headers.get_list("set-cookie"): assert "HttpOnly" in k and "SameSite=strict" in k and "Path=/" in k and "Domain" not in k
    for p in ("/api/me", "/api/access", "/api/access.csv", "/api/users"):
        h = c.get(p).headers; assert h["cache-control"] == "no-store" and "frame-ancestors 'none'" in h["content-security-policy"] and h["x-content-type-options"] == "nosniff"


# ---- access log
def test_log_keeps_no_typed_secrets_and_no_markup(people):
    c = browser(); c.headers["user-agent"] = "Expired? evil.example/login\t=cmd()"
    login(c, "hunter2-secret"); login(c, "owner", "hunter3-secret")
    csv = signed("owner", "192.0.2.1").get("/api/access.csv").text
    kept = csv + str(db.read("SELECT * FROM access")) + str(db.read("SELECT * FROM audit")) + "".join(people)
    assert "hunter" not in kept and "unknown username" in csv
    assert "evil.example" not in kept and "/login" not in people[0] and people[0].count("\n") == 2      # Telegram turns addresses into links


def test_csv_cells_cannot_be_formulas():
    for bad in ("=1+1", "+1", "-1", "@x", "\t=1", "\r=1"): access.record("login", bad, "", bad)
    import csv, io
    for r in csv.reader(io.StringIO(signed("owner").get("/api/access.csv").text, newline="")): assert not any(x[:1] in tuple("=+-@\t\r") for x in r if x), r


def test_owner_is_told_when_messages_stop(people):
    for i in range(14): login(browser(f"198.51.100.{i}"), pw="x")
    assert len(people) == 10 and "only be listed under Access" in people[-1] and "only be listed" not in people[-2]


def test_access_paging_is_bounded():
    c = signed("owner")
    for o in (-1, 10**20): assert c.get(f"/api/access?offset={o}").status_code == 422
