"""News and incidents near ships, and outgoing webhooks."""

import logging
import secrets
import time

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field, field_validator

import webhooks
from api.auth import current, need
from api.reply import Route
from config import settings
from database import audit, db
from detection import signals
from fleet import fleet
from ontology.models import ALERT_TYPES

log = logging.getLogger("signals")
router = APIRouter(route_class=Route, tags=["signals"], dependencies=[Depends(current)])
admin = need("admin")


def jobs() -> list:
    """Coroutines started with the app."""
    return [signals.run(), webhooks.sender.run()] if settings.live_feeds else []


@router.get("/signals")
def feed(hours: int = Query(168, ge=1, le=2160), kind: str = Query("", max_length=12)):
    """The last reports, one entry per event. kind: one of KINDS, incidents, or map. For navigation: the official warnings in force."""
    if kind and kind not in signals.KINDS and kind not in ("incidents", "map"): raise HTTPException(422, "Unknown kind")
    items = signals.feed(hours, only=kind)
    if kind == "map": return {"items": items}
    if kind == "navigation": items = sorted(items + signals.warnings(), key=lambda r: -r["ts"])
    return {"items": items, "sources": signals.sources(), "kinds": signals.KINDS, "precision": signals.PRECISION}


@router.get("/signals/near")
def near(lat: float = Query(ge=-90, le=90), lon: float = Query(ge=-180, le=180), radius: float = Query(150, ge=1, le=600), days: int = Query(14, ge=1, le=90)):
    return {"items": signals.near(lat, lon, radius, days)[:60], "regional": signals.regional(lat, lon, days)[:20]}


@router.get("/signals/ship/{mmsi}")
def ship(mmsi: int):
    """What the news tab shows: reports naming the ship, then specific events near it, then reports for the wider area."""
    v = fleet.v.get(mmsi) or next(iter(db.read("SELECT name,imo,type,lat,lon FROM vessels WHERE mmsi=?", (mmsi,))), None)
    if v is None: raise HTTPException(404, "Vessel not known")
    get = (lambda k: v[k]) if isinstance(v, dict) else (lambda k: getattr(v, k))
    at = (get("lat"), get("lon")) if get("lat") is not None else None
    named = signals.named(get("name") or "", get("imo") or None, get("type") or 0, at)
    ids = {r["id"] for r in named}
    return {"named": named[:30], "near": [r for r in signals.near(*at) if r["id"] not in ids][:30] if at else [], "regional": [r for r in signals.regional(*at) if r["id"] not in ids][:15] if at else [],
            "kinds": signals.KINDS, "precision": signals.PRECISION, "placed": bool(at), "stale": not any(s["ok"] > time.time() - 6 * 3600 for s in signals.sources())}


# ---------------------------------------------------------------- webhooks
class Hook(BaseModel):
    name: str = Field(min_length=1, max_length=60)
    url: str = Field("", max_length=1000)              # when editing, empty keeps the stored address
    format: str = Field("json", pattern="^(json|slack|discord|teams)$")
    min_severity: int = Field(2, ge=1, le=4)
    types: list[str] = Field(default=[], max_length=40)
    watch_only: bool = False
    enabled: bool = True
    new_secret: bool = False

    @field_validator("types")
    @classmethod
    def known(cls, v):
        if any(t not in ALERT_TYPES for t in v): raise ValueError("unknown alert type")
        return sorted(set(v))


def _hook(i):
    r = db.read("SELECT * FROM webhooks WHERE id=?", (i,))
    if not r: raise HTTPException(404, "No such webhook")
    return r[0]


def _checked(url):
    try: webhooks.check_url(url)
    except webhooks.Refused as e: raise HTTPException(422, str(e)) from None
    return url.strip()


@router.get("/webhooks")
def hooks(u: dict = Depends(admin)):
    """Everything but the secret and the full address."""
    out = []
    for h in db.read("SELECT * FROM webhooks ORDER BY id"):
        out.append({k: h[k] for k in ("id", "name", "format", "min_severity", "created_by", "ts", "last_ok", "error")} | {"url": webhooks.masked(h["url"]), "types": h["types"].split(",") if h["types"] else [],
                   "watch_only": bool(h["watch_only"]), "enabled": bool(h["enabled"]), "waiting": len(webhooks.sender.wait.get(h["id"], [])),
                   "log": db.read("SELECT ts,alerts,status,ms,error,test FROM webhook_log WHERE hook=? ORDER BY id DESC LIMIT 10", (h["id"],))})
    return {"items": out, "types": ALERT_TYPES, "max": webhooks.MAX_HOOKS, "sent_mb": round(webhooks.spent() / 1048576, 2), "allowance_mb": webhooks.MONTHLY >> 20, "sending": settings.live_feeds}


@router.post("/webhooks")
def add_hook(p: Hook, request: Request, u: dict = Depends(admin)):
    """The answer holds the signing secret. It is shown this once and cannot be read again."""
    if db.read("SELECT count(*) n FROM webhooks")[0]["n"] >= webhooks.MAX_HOOKS: raise HTTPException(409, f"At most {webhooks.MAX_HOOKS} webhooks")
    url = _checked(p.url)
    i = db.write("INSERT INTO webhooks(name,url,nonce,format,min_severity,types,watch_only,enabled,origin,created_by,ts,error) VALUES(?,?,?,?,?,?,?,?,?,?,?,'')",
                 (p.name.strip(), url, secrets.token_hex(16), p.format, p.min_severity, ",".join(p.types), int(p.watch_only), int(p.enabled), str(request.base_url).rstrip("/"), u["name"], int(time.time())))
    audit(u["name"], "webhook_added", f"{p.name.strip()} to {webhooks.urlsplit(url).hostname}")
    return {"id": i, "secret": webhooks.secret(_hook(i))}


@router.put("/webhooks/{i}")
def edit_hook(i: int, p: Hook, u: dict = Depends(admin)):
    h = _hook(i)
    url = _checked(p.url) if p.url.strip() else h["url"]
    nonce = secrets.token_hex(16) if p.new_secret else h["nonce"]
    db.write("UPDATE webhooks SET name=?,url=?,nonce=?,format=?,min_severity=?,types=?,watch_only=?,enabled=?,error=CASE WHEN ? THEN '' ELSE error END WHERE id=?",
             (p.name.strip(), url, nonce, p.format, p.min_severity, ",".join(p.types), int(p.watch_only), int(p.enabled), p.enabled and not h["enabled"] or url != h["url"], i))
    webhooks.sender.tries.pop(i, None); webhooks.sender.next.pop(i, None)
    audit(u["name"], "webhook_changed", p.name.strip() + (", new address" if url != h["url"] else "") + (", new secret" if p.new_secret else "") + (", switched off" if h["enabled"] and not p.enabled else ""))
    return {"ok": True} | ({"secret": webhooks.secret(_hook(i))} if p.new_secret else {})


@router.delete("/webhooks/{i}")
def del_hook(i: int, u: dict = Depends(admin)):
    h = _hook(i)
    db.write("DELETE FROM webhooks WHERE id=?", (i,)); db.write("DELETE FROM webhook_log WHERE hook=?", (i,))
    audit(u["name"], "webhook_removed", h["name"])
    return {"ok": True}


_tested: dict[int, float] = {}


@router.post("/webhooks/{i}/test")
def test_hook(i: int, u: dict = Depends(admin)):
    if not settings.lookups: raise HTTPException(409, "Outgoing calls are switched off on this server")
    h = _hook(i)
    if time.time() - _tested.get(i, 0) < 5: raise HTTPException(429, "Wait a few seconds between tests")
    _tested[i] = time.time()
    status, err = webhooks.deliver(h, [webhooks.EXAMPLE], test=True)
    audit(u["name"], "webhook_tested", f"{h['name']}: {err or status}")
    return {"ok": not err, "status": status, "error": err}
