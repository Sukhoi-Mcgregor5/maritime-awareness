"""Who used the site, when and from where. One row per visit, plus refused sign-ins; the owner is told on Telegram."""

import csv
import io
import logging
import re
import sqlite3
import threading
import time
from collections import deque

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

import notify
from api.reply import Route
from database import audit, db
from ingestion import geoip

IDLE = 1800                                    # a longer silence ends the visit
_lock = threading.RLock()
log = logging.getLogger("access")
_open: dict[str, dict] = {}                    # session key -> current visit
_refused: deque = deque()                      # times of refused-sign-in messages, capped per hour
_told: dict[str, float] = {}


def device(ua: str) -> str:
    has = lambda *k: any(x in ua for x in k)
    os = ("iPhone" if has("iPhone") else "iPad" if has("iPad") else "Android" if has("Android") else "Windows" if has("Windows") else
          "ChromeOS" if has("CrOS") else "Mac" if has("Macintosh") else "Linux" if has("Linux") else "")
    br = ("Edge" if has("Edg/", "EdgA/", "EdgiOS") else "Opera" if has("OPR/") else "Samsung Internet" if has("SamsungBrowser") else "Firefox" if has("Firefox/", "FxiOS") else
          "Chrome" if has("Chrome/", "CriOS") else "Safari" if has("Safari/") else "")
    return " on ".join(x for x in (br, os) if x) or re.sub(r"[^\w -]", "", ua)[:40] or "Unknown device"


def may_manage(name: str, u: dict):
    """An admin cannot act on an older admin: removing the owner and adding the name again would be a password change."""
    t = {r["name"]: r for r in db.read("SELECT name,role,ts FROM users WHERE name IN (?,?)", (name, u["name"]))}
    if name not in t: raise HTTPException(404, "No such user")
    if u["name"] not in t: raise HTTPException(401, "Sign in required")
    if name != u["name"] and t[name]["role"] == "admin" and t[name]["ts"] <= t[u["name"]]["ts"]: raise HTTPException(403, "This admin account is older than yours, so it can only be managed on the server")


def client(request: Request) -> tuple[str, str]:
    return request.client.host if request.client else "", device(request.headers.get("user-agent", "")[:400])


def _where(ip):
    g = geoip.lookup(ip)
    return (g["place"] or "Unknown place") + (f" ({g['network']})" if g["network"] else "")


def record(event: str, user: str, ip: str, dev: str, session="") -> int:
    now = int(time.time())
    return db.write("INSERT INTO access(ts,last,user,event,ip,device,session) VALUES(?,?,?,?,?,?,?)", (now, now, user, event, ip, dev, session))


def signed_in(user: str, request: Request, session: str):
    ip, dev = client(request)
    first = not db.read("SELECT 1 FROM access WHERE user=? AND event IN ('login','return') LIMIT 1", (user,))
    with _lock: _open[session] = {"id": record("login", user, ip, dev, session), "ip": ip, "last": time.time(), "saved": time.time()}
    notify.send(f"Maritime: {user} signed in\n{_where(ip)}\n{dev}, IP {ip}" + ("\nFirst sign-in for this account" if first else ""))


def refused(name: str, request: Request, blocked=False):
    ip, dev = client(request)
    known = bool(db.read("SELECT 1 FROM users WHERE name=?", (name,)))
    who = name if known else "unknown username"        # people type passwords here by mistake, so never keep it
    record("blocked" if blocked else "failed", who, ip, dev)
    now = time.time()
    with _lock:
        while _refused and now - _refused[0] > 3600: _refused.popleft()
        if len(_told) > 2000: _told.clear()
        k = f"{ip} {blocked}"
        if len(_refused) >= 10 or now - _told.get(k, 0) < 3600 or not (known or blocked): return
        _refused.append(now); _told[k] = now
        last = len(_refused) == 10
    notify.send(f"Maritime: {'sign-ins blocked for 15 minutes after repeated failures' if blocked else 'wrong password'} ({who})\n{_where(ip)}\n{dev}, IP {ip}" + ("\nMore refused sign-ins in the next hour will only be listed under Access" if last else ""))


def _try(fn, *a):
    """On a full or busy disk the visit goes unrecorded; people who are signed in can still read."""
    try: return fn(*a)
    except sqlite3.OperationalError as e: log.error("visit not recorded: %s", e)


def touch(user: str, request: Request, session: str):
    """Called on every signed-in request. Extends the visit, or starts a new one after a break or in another place."""
    now, ip = time.time(), request.client.host if request.client else ""
    v = _open.get(session)
    if v and ip == v["ip"] and now - v["last"] < IDLE and now - v["saved"] < 60:
        v["last"] = now
        return
    with _lock:
        v = _open.get(session)
        if not v and (r := db.read("SELECT id,ip,last FROM access WHERE session=? ORDER BY id DESC LIMIT 1", (session,))):
            v = _open[session] = r[0] | {"saved": 0}
        moved = v and ip != v["ip"] and geoip.lookup(ip)["place"] != geoip.lookup(v["ip"])["place"]
        if v and now - v["last"] < IDLE and not moved:
            v["last"] = now
            if now - v["saved"] >= 60:
                v["saved"] = now
                _try(db.write, "UPDATE access SET last=? WHERE id=?", (int(now), v["id"]))
            return
        ip, dev = client(request)
        new_ip = not db.read("SELECT 1 FROM access WHERE user=? AND ip=? AND event IN ('login','return') LIMIT 1", (user["name"], ip))
        if len(_open) > 2000: _open.clear()
        _open[session] = {"id": _try(record, "return", user["name"], ip, dev, session), "ip": ip, "last": now, "saved": now}
    if user["role"] != "admin" or new_ip:
        notify.send(f"Maritime: {user['name']} is back" + (" from a new address" if new_ip else "") + f"\n{_where(ip)}\n{dev}, IP {ip}")


def rows(user="", event="", limit=200, offset=0):
    w, a = ["1"], []
    if user: w.append("user=?"); a.append(user)
    if event == "visits": w.append("event IN ('login','return')")
    if event == "refused": w.append("event IN ('failed','blocked')")
    q, now = " AND ".join(w), time.time()
    live = {v["id"]: v["last"] for v in list(_open.values())}
    out = db.read(f"SELECT id,ts,last,user,event,ip,device FROM access WHERE {q} ORDER BY id DESC LIMIT ? OFFSET ?", (*a, limit, offset))
    for r in out:
        r["last"] = int(max(r["last"], live.get(r["id"], 0)))
        r |= geoip.lookup(r["ip"])
        r["online"] = r["id"] in live and now - r["last"] < 90
    return {"total": db.read(f"SELECT count(*) n FROM access WHERE {q}", a)[0]["n"], "items": out}


def make_router(admin):
    router = APIRouter(route_class=Route, tags=["access"], dependencies=[Depends(admin)])

    @router.get("/access")
    def access(user: str = "", event: str = "", offset: int = Query(0, ge=0, le=10**9)):
        return rows(user, event, 100, offset) | {"telegram": notify.enabled(), "telegram_error": notify.status["error"],
                                                "users": [r["user"] for r in db.read("SELECT DISTINCT user FROM access ORDER BY 1")]}

    @router.get("/access.csv")
    def access_csv(user: str = "", event: str = ""):
        f = io.StringIO()
        w = csv.writer(f)
        w.writerow(["started_utc", "last_active_utc", "user", "event", "place", "network", "ip", "device"])
        iso = lambda t: time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t))
        safe = lambda s: "'" + s if s[:1] in ("=", "+", "-", "@", "\t", "\r") else s
        for r in rows(user, event, 50000)["items"]: w.writerow([iso(r["ts"]), iso(r["last"]), *(safe(r[k]) for k in ("user", "event", "place", "network", "ip", "device"))])
        return Response(f.getvalue(), media_type="text/csv", headers={"Content-Disposition": 'attachment; filename="access-log.csv"'})

    @router.post("/access/test")
    def test():
        if not notify.enabled(): raise HTTPException(409, "Telegram is not set up on this server")
        notify.send("Maritime: test message. Sign-in alerts are working.")
        return {"ok": True}

    @router.post("/users/{name}/signout")
    def sign_out(name: str, u: dict = Depends(admin)):
        may_manage(name, u)
        if name == u["name"]: raise HTTPException(400, "Use the sign-out button for your own account")
        db.write("DELETE FROM sessions WHERE user=?", (name,))
        audit(u["name"], "user_signed_out", name)
        return {"ok": True}
    return router
