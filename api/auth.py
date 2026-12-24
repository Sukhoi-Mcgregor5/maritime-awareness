"""Accounts, sessions and roles. Passwords: scrypt. Session tokens: random, stored hashed."""

import hashlib
import hmac
import secrets
import time
from collections import defaultdict, deque

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

from api import access
from config import settings
from database import audit, db

router = APIRouter(tags=["auth"])
ROLES = {"viewer": 0, "analyst": 1, "admin": 2}
COOKIE, TTL = "mda_session", 30 * 86400
_fails: dict[str, deque] = defaultdict(deque)


def hash_password(pw: str) -> str:
    salt = secrets.token_bytes(16)
    return salt.hex() + ":" + hashlib.scrypt(pw.encode(), salt=salt, n=2**14, r=8, p=1).hex()


def check_password(pw: str, stored: str) -> bool:
    salt, h = stored.split(":")
    return hmac.compare_digest(hashlib.scrypt(pw.encode(), salt=bytes.fromhex(salt), n=2**14, r=8, p=1).hex(), h)


_DUMMY = hash_password(secrets.token_hex(8))
_digest = lambda t: hashlib.sha256(t.encode()).hexdigest()


def current(request: Request) -> dict:
    t = request.cookies.get(COOKIE)
    r = db.read("SELECT u.name,u.role FROM sessions s JOIN users u ON u.name=s.user WHERE s.token=? AND s.expires>?", (_digest(t), int(time.time()))) if t else None
    if not r: raise HTTPException(401, "Sign in required")
    access.touch(r[0], request, _digest(t)[:24])
    return r[0]


def need(role: str):
    def dep(request: Request, u: dict = Depends(current)):
        if ROLES[u["role"]] < ROLES[role]: raise HTTPException(403, f"Needs the {role} role")
        return u
    return dep


class Login(BaseModel):
    username: str = Field(max_length=64)
    password: str = Field(max_length=256)


@router.post("/login")
def login(p: Login, request: Request, response: Response):
    ip, now = request.client.host if request.client else "?", time.time()
    if len(_fails) > 5000: _fails.clear()
    q = _fails[ip]
    while q and now - q[0] > 900: q.popleft()
    if len(q) >= 8: raise HTTPException(429, "Too many attempts. Try again in 15 minutes.")
    r = db.read("SELECT * FROM users WHERE name=?", (p.username.strip().lower(),))
    ok = check_password(p.password, r[0]["hash"] if r else _DUMMY)
    if not (r and ok):
        q.append(now); access.refused(p.username.strip().lower(), request, blocked=len(q) >= 8)
        raise HTTPException(401, "Wrong username or password")
    token = secrets.token_urlsafe(32)
    db.write("INSERT INTO sessions VALUES(?,?,?)", (_digest(token), r[0]["name"], int(now) + TTL))
    access.signed_in(r[0]["name"], request, _digest(token)[:24])
    response.set_cookie(COOKIE, token, max_age=TTL, httponly=True, secure=settings.cookie_secure, samesite="strict", path="/")
    return {"name": r[0]["name"], "role": r[0]["role"]}


@router.post("/logout")
def logout(request: Request, response: Response):
    if t := request.cookies.get(COOKIE): db.write("DELETE FROM sessions WHERE token=?", (_digest(t),))
    response.delete_cookie(COOKIE, path="/")
    return {"ok": True}


@router.get("/me")
def me(u: dict = Depends(current)): return u


class NewPassword(BaseModel):
    old: str = Field(max_length=256)
    new: str = Field(min_length=10, max_length=256)


@router.post("/password")
def change_password(p: NewPassword, request: Request, u: dict = Depends(current)):
    if not check_password(p.old, db.read("SELECT hash FROM users WHERE name=?", (u["name"],))[0]["hash"]):
        raise HTTPException(400, "Current password is wrong")
    db.write("UPDATE users SET hash=? WHERE name=?", (hash_password(p.new), u["name"]))
    db.write("DELETE FROM sessions WHERE user=? AND token!=?", (u["name"], _digest(request.cookies[COOKIE])))
    audit(u["name"], "password_changed")
    return {"ok": True}


router.include_router(access.make_router(need("admin")))


class User(BaseModel):
    name: str = Field(pattern=r"^[a-z0-9._-]{2,32}$")
    role: str = Field(pattern="^(viewer|analyst|admin)$")
    password: str = Field(min_length=10, max_length=256)


@router.get("/users")
def users(u: dict = Depends(need("admin"))): return db.read("SELECT name,role,ts FROM users ORDER BY name")


@router.post("/users")
def add_user(p: User, u: dict = Depends(need("admin"))):
    if db.read("SELECT 1 FROM users WHERE name=?", (p.name,)): raise HTTPException(409, "That username exists")
    db.write("INSERT INTO users VALUES(?,?,?,?)", (p.name, p.role, hash_password(p.password), int(time.time())))
    audit(u["name"], "user_added", f"{p.name} ({p.role})")
    return {"ok": True}


@router.delete("/users/{name}")
def del_user(name: str, u: dict = Depends(need("admin"))):
    if name == u["name"]: raise HTTPException(400, "You cannot remove your own account")
    db.write("DELETE FROM users WHERE name=?", (name,)); db.write("DELETE FROM sessions WHERE user=?", (name,))
    audit(u["name"], "user_removed", name)
    return {"ok": True}
