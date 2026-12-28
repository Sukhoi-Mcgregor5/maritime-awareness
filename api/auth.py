"""Accounts, sessions and roles. Passwords: scrypt. Session tokens: random, stored hashed."""

import hashlib
import hmac
import ipaddress
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

import notify
from api import access
from config import settings
from database import audit, db

router = APIRouter(tags=["auth"])
ROLES = {"viewer": 0, "analyst": 1, "admin": 2}
_HOST = "__Host-" if settings.cookie_secure else ""      # neighbours on sslip.io cannot set a cookie with this prefix for us
COOKIE, DEVICE, TTL = _HOST + "mda_session", _HOST + "mda_device", 30 * 86400
TRIES, DAILY = 8, 30                                     # wrong guesses per 15 minutes and per day
_fails: dict[str, list] = {}                             # who guessed -> times, least recently used first
_lock = threading.Lock()
_slots = {False: threading.Semaphore(2), True: threading.Semaphore(1)}      # a hash takes 16 MB and a whole CPU
_busy = {False: 0, True: 0}


def hash_password(pw: str) -> str:
    salt = secrets.token_bytes(16)
    return salt.hex() + ":" + hashlib.scrypt(pw.encode(), salt=salt, n=2**14, r=8, p=1).hex()


def check_password(pw: str, stored: str) -> bool:
    salt, h = stored.split(":")
    return hmac.compare_digest(hashlib.scrypt(pw.encode(), salt=bytes.fromhex(salt), n=2**14, r=8, p=1).hex(), h)


_DUMMY = hash_password(secrets.token_hex(8))
_digest = lambda t: hashlib.sha256(t.encode()).hexdigest()


def same_origin(request: Request):
    """Every other sslip.io site counts as "same site" to a browser, so SameSite cookies alone do not stop forged requests."""
    o = request.headers.get("origin")
    if o is not None and request.method not in ("GET", "HEAD") and urlsplit(o).netloc != request.headers.get("host"): raise HTTPException(403, "Request came from another site")


def current(request: Request) -> dict:
    same_origin(request)
    t = request.cookies.get(COOKIE)
    r = db.read("SELECT u.name,u.role FROM sessions s JOIN users u ON u.name=s.user WHERE s.token=? AND s.expires>?", (_digest(t), int(time.time()))) if t else None
    if not r: raise HTTPException(401, "Sign in required")
    access.touch(r[0], request, _digest(t)[:24])
    return r[0]


def need(role: str):
    def dep(request: Request, u: dict = Depends(current)):
        if ROLES[u["role"]] < ROLES[role]: raise HTTPException(403, f"Needs the {role} role")
        return u
    dep.role = role          # lets the tests read what a route asks for
    return dep


class Login(BaseModel):
    username: str = Field(max_length=64)
    password: str = Field(max_length=256)


def _mark(user: dict, nonce: str) -> str:
    """Proof that a browser has signed in to this account before. Keyed by the password hash, so a reset voids it."""
    return nonce + "." + hmac.new(user["hash"].encode(), f"{user['name']} {nonce}".encode(), "sha256").hexdigest()


def _guesser(request: Request, user: dict | None) -> tuple[str, bool]:
    """Who pays for a wrong guess. A browser that signed in before pays for itself, so nobody else can lock its owner out."""
    c = request.cookies.get(DEVICE, "")
    if user and hmac.compare_digest(c.encode(), _mark(user, c.split(".")[0]).encode()): return "device " + c, True
    ip = request.client.host if request.client else "?"
    try: a = ipaddress.ip_address(ip)
    except ValueError: return ip, False
    if a.version == 6: ip = str(a.ipv4_mapped or ipaddress.ip_network((int(a) >> 64 << 64, 64)))      # one customer holds a whole /64
    return ip, False


def _reserve(who: str, now: float) -> list:
    """Counts the guess before checking it, so parallel guesses cannot slip through."""
    with _lock:
        q = _fails[who] = _fails.pop(who, [])          # the same list throughout: a success takes its own entry back out
        q[:] = [t for t in q if now - t < 86400]
        if len(_fails) > 20000: del _fails[next(iter(_fails))]      # more than two slots can check in 15 minutes
        if len(q) >= DAILY: raise HTTPException(429, "Too many attempts. Try again tomorrow.")
        if len(q) >= TRIES and now - q[-TRIES] < 900: raise HTTPException(429, "Too many attempts. Try again in 15 minutes.")
        q.append(now)
        return q


@contextmanager
def _turn(known: bool):
    """Few hashes at once, a short line, and a lane of their own for known browsers: a flood must not exhaust memory or threads."""
    with _lock:
        if _busy[known] >= 8: raise HTTPException(503, "Busy. Try again in a few seconds.", {"Retry-After": "5"})
        _busy[known] += 1
    try:
        with _slots[known]: yield
    finally:
        with _lock: _busy[known] -= 1


@router.post("/login", dependencies=[Depends(same_origin)])
def login(p: Login, request: Request, response: Response):
    now, name = time.time(), p.username.strip().lower()
    r = db.read("SELECT * FROM users WHERE name=?", (name,))
    who, known = _guesser(request, r[0] if r else None)
    q = _reserve(who, now)
    try:
        with _turn(known): ok = check_password(p.password, r[0]["hash"] if r else _DUMMY)
    except HTTPException:
        with _lock: q.remove(now)
        raise
    if not (r and ok):
        access.refused(name, request, blocked=len(q) >= DAILY or len(q) >= TRIES and now - q[-TRIES] < 900)
        raise HTTPException(401, "Wrong username or password")
    with _lock: q.remove(now)
    token, user = secrets.token_urlsafe(32), r[0]
    if old := request.cookies.get(COOKIE): db.write("DELETE FROM sessions WHERE token=?", (_digest(old),))
    # the account may have been removed or its password reset while the hash was being checked
    db.write("INSERT INTO sessions SELECT ?,name,? FROM users WHERE name=? AND hash=?", (_digest(token), int(now) + TTL, user["name"], user["hash"]))
    access.signed_in(user["name"], request, _digest(token)[:24])
    for k, v, age in ((COOKIE, token, TTL), (DEVICE, _mark(user, secrets.token_hex(8)), 365 * 86400)):
        response.set_cookie(k, v, max_age=age, httponly=True, secure=settings.cookie_secure, samesite="strict", path="/")
    return {"name": user["name"], "role": user["role"]}


@router.post("/logout", dependencies=[Depends(same_origin)])
def logout(request: Request, response: Response):
    if t := request.cookies.get(COOKIE): db.write("DELETE FROM sessions WHERE token=?", (_digest(t),))
    response.delete_cookie(COOKIE, path="/", secure=settings.cookie_secure, httponly=True, samesite="strict")
    return {"ok": True}


@router.get("/me")
def me(u: dict = Depends(current)): return u


router.include_router(access.make_router(need("admin")))


class User(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9._-]{2,32}$")
    role: str = Field(pattern="^(viewer|analyst|admin)$")
    password: str = Field(min_length=10, max_length=256)


@router.get("/users")
def users(u: dict = Depends(need("admin"))): return db.read("SELECT name,role,ts FROM users ORDER BY name")


@router.post("/users")
def add_user(p: User, u: dict = Depends(need("admin"))):
    with _turn(True): h = hash_password(p.password)
    try: db.write("INSERT INTO users VALUES(?,?,?,?)", (p.name, p.role, h, int(time.time())))
    except sqlite3.IntegrityError: raise HTTPException(409, "That username exists")
    audit(u["name"], "user_added", f"{p.name} ({p.role})")
    notify.send(f"Maritime: {u['name']} added the account {p.name} ({p.role})")
    return {"ok": True}


@router.delete("/users/{name}")
def del_user(name: str, u: dict = Depends(need("admin"))):
    if name == u["name"]: raise HTTPException(400, "You cannot remove your own account")
    access.may_manage(name, u)
    db.write("DELETE FROM users WHERE name=?", (name,)); db.write("DELETE FROM sessions WHERE user=?", (name,))
    audit(u["name"], "user_removed", name)
    notify.send(f"Maritime: {u['name']} removed the account {name}")
    return {"ok": True}
