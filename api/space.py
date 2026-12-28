"""Satellite checks: is a ship where it says, and is anything there that says nothing?"""

import asyncio
import json
import logging
import time
from collections import deque

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from api.auth import current, need
from api.reply import Route
from config import settings
from database import audit, db
from detection import space
from fleet import fleet
from ingestion import imagery

log = logging.getLogger("space")
router = APIRouter(route_class=Route, tags=["space"], dependencies=[Depends(current)])
_checks: deque = deque()
PER_MINUTE = 10
_one = asyncio.Semaphore(2)          # pictures are the largest thing this process holds in memory


def jobs() -> list:
    """Coroutines started with the app."""
    return [space.watch()] if settings.live_feeds else []


@router.get("/space/detections")
def detections(hours: int = 72):
    """What the automatic radar watch found. Structures and small unexplained echoes are left out."""
    since = int(time.time()) - max(1, min(hours, 14 * 24)) * 3600
    rows = db.read("SELECT id,ts,area,lat,lon,length length_m,kind,mmsi,distance_m,note FROM space_objects WHERE ts>? AND kind IN ('matched','unseen','possible','nocover') ORDER BY kind='unseen' DESC, ts DESC LIMIT 1500", (since,))
    for r in rows:
        if r["mmsi"]: r["name"] = space.ship(r["mmsi"])["name"]
    scenes = db.read("SELECT area,scene,ts,status,done,stats FROM space_scenes WHERE ts>? AND status IN ('done','scanning') ORDER BY ts DESC LIMIT 60", (since,))
    for s in scenes: s["stats"] = json.loads(s["stats"] or "{}")
    return {"items": [{k: v for k, v in r.items() if v not in (None, "")} for r in rows], "scenes": scenes, "running": settings.live_feeds}


@router.get("/space/{mmsi}")
def ship_passes(mmsi: int, days: int = 14):
    """Recent satellite passes that covered the ship, and what earlier checks concluded."""
    days, error, found = max(1, min(days, 14)), None, {"passes": [], "unknown": 0, "remark": ""}
    if not settings.lookups: error = "Satellite lookups are switched off on this server"
    else:
        try: found = space.passes(mmsi, days)
        except imagery.Unavailable as e: error = str(e)
    return {"ship": space.ship(mmsi), **found, "checks": space.evidence(mmsi, days), "error": error}


class Check(BaseModel):
    scene: str | None = Field(None, pattern=r"^S[12][A-Z0-9_]{20,90}$")


def _pick(mmsi, scene):
    """(pass, stored answer) for the named pass, or for the most recent one worth looking at. Asks the wider network only when our own reports are not enough."""
    def choose(found):
        if scene: return next((p for p in found["passes"] if p["scene"] == scene), None)
        return next((p for p in found["passes"] if p["usable"] and not p["edge"] and (p["cloud"] or 0) < 70), None)
    found = space.passes(mmsi)
    p = choose(found)
    if not p or p["err_m"] > 350:
        found = space.passes(mmsi, archive=True)
        p = choose(found) or p
    if not p: raise HTTPException(404, " ".join(filter(None, ("No recent satellite pass covered this ship at a time when we knew where it was.", found["remark"]))))
    made = db.read("SELECT made FROM space_checks WHERE mmsi=? AND scene=?", (mmsi, p["scene"]))
    old = next((r for r in space.evidence(mmsi) if r["scene"] == p["scene"] and not r["auto"]), None) if made and time.time() - made[0]["made"] < 600 else None
    return p, old


@router.post("/space/{mmsi}/check")
async def check(mmsi: int, body: Check | None = None, u: dict = Depends(need("analyst"))):
    """Look at one pass now. The answer is stored as evidence."""
    if not settings.lookups: raise HTTPException(503, "Satellite lookups are switched off on this server")
    now = time.time()
    while _checks and now - _checks[0] > 60: _checks.popleft()
    if len(_checks) >= PER_MINUTE: raise HTTPException(429, "Too many satellite checks this minute, try again shortly")
    _checks.append(now)
    try:
        async with _one:
            p, old = await asyncio.to_thread(_pick, mmsi, body.scene if body else None)
            if old: return old
            v = await asyncio.to_thread(lambda: space.check(mmsi, imagery.scene(p["collection"], p["scene"]), space.positions(mmsi)))
    except imagery.Unavailable as e: raise HTTPException(503, str(e)) from None
    if fleet.engine: space.raise_absent(mmsi, v)
    await asyncio.to_thread(audit, u["name"], "satellite_check", f"{mmsi} {p['scene']} {v['result']}")
    return next(r for r in await asyncio.to_thread(space.evidence, mmsi) if r["scene"] == p["scene"])
