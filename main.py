"""Maritime domain awareness: one process holding the live picture, the detectors and the API."""

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

import anyio.to_thread
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.gzip import GZipMiddleware

from api import analyst, assess, auth, data, links, signals, space, voyage
from config import ROOT, settings
from database import db
from detection.engine import Engine
from fleet import fleet
from ingestion import digitraffic, geoip, openwaters, reference
from ontology.models import CHOKEPOINTS, HOTSPOTS

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("main")
FEATURES = (links, space, voyage, signals, assess)      # each has a router and jobs()
STATIC = ROOT / "frontend" / "static"
egress = {"n": 0}
MAX_BODY = 1 << 20


async def every(seconds, fn, first=0, retry=None):
    await asyncio.sleep(first)
    while True:
        try:
            await fn()
            wait = seconds
        except Exception:
            log.exception("%s failed", fn.__name__)
            wait = retry or seconds
        await asyncio.sleep(wait)


def sent() -> int:
    """Bytes this machine has sent since boot (everything on it counts towards the free allowance), or 0 if unknown."""
    try: return sum(int((p / "statistics/tx_bytes").read_text()) for p in Path("/sys/class/net").iterdir() if p.name != "lo")
    except OSError: return 0


async def save():
    t = time.time()
    rows, chunks = await fleet.save()
    n, egress["n"] = egress["n"], 0
    if tx := sent():
        last = await asyncio.to_thread(db.get, "nic_tx", tx)
        n = tx - last if tx >= last else tx          # the counter restarts at boot
        await asyncio.to_thread(db.set, "nic_tx", tx)
    k = "egress:" + time.strftime("%Y-%m")
    await asyncio.to_thread(lambda: db.set(k, db.get(k, 0) + n))
    log.info("saved %d vessels, %d track chunks in %.1fs", rows, chunks, time.time() - t)


async def housekeeping():
    fleet.evict()
    await fleet.purge()


async def listings():
    if time.time() - (await asyncio.to_thread(db.get, "listings_ts") or 0) < 20 * 3600: return
    rows = await reference.fetch_listings()
    if len(rows) < 5000: raise RuntimeError(f"only {len(rows)} listings; keeping the previous set")
    await asyncio.to_thread(db.replace_all, "DELETE FROM listings", "INSERT OR REPLACE INTO listings VALUES(?,?,?,?,?,?,?,?,?)", rows)
    await asyncio.to_thread(db.set, "listings_ts", int(time.time()))
    fleet.set_listings(await db.aread("SELECT * FROM listings"))
    log.info("sanctions list refreshed: %d vessels", len(rows))


async def locations(): await asyncio.to_thread(geoip.refresh)


async def hazards():
    fleet.hazards = await reference.fetch_hazards()


@asynccontextmanager
async def lifespan(app):
    anyio.to_thread.current_default_thread_limiter().total_tokens = 16          # each worker thread holds a database connection
    if not db.read("SELECT 1 FROM users") and (pw := os.environ.get("ADMIN_PASSWORD")):
        db.write("INSERT INTO users VALUES('admin','admin',?,?)", (auth.hash_password(pw), int(time.time())))
    geoip.load()
    fleet.load()
    fleet.engine = Engine(fleet)
    fleet.engine.load()
    jobs = [fleet.engine.run(), fleet.engine.writer(), every(600, save, 600), every(3600, housekeeping, 900), every(3600, listings, 2, retry=600),
            every(1800, hazards, 5), every(900, fleet.record_stats, 240)]
    if settings.live_feeds:
        follow = lambda: list(fleet.watch)[:10]
        jobs += [every(86400, locations, 15, retry=3600), openwaters.stream(list(CHOKEPOINTS.values()), follow, *fleet.feed("Chokepoints"), fleet.watch_changed),
                 openwaters.stream(list(HOTSPOTS.values()), list, *fleet.feed("Hotspots"), delay=20), digitraffic.poll(*fleet.feed("Finland")), every(1800, fleet.engine.recheck_gaps, 1200)]
    for m in FEATURES: jobs += m.jobs()
    tasks = [asyncio.create_task(j) for j in jobs]
    yield
    for t in tasks: t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    for step in (fleet.engine.stop, save):
        try: await step()
        except Exception: log.exception("%s failed while stopping", step.__name__)
    log.info("state saved, stopping")


app = FastAPI(title="Maritime Domain Awareness", version="2.0", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.include_router(auth.router, prefix="/api")
app.include_router(data.router, prefix="/api")
app.include_router(analyst.router, prefix="/api")
for m in FEATURES: app.include_router(m.router, prefix="/api")


@app.get("/healthz")
def healthz():
    stale = not fleet.last_msg or time.time() - fleet.last_msg > 1500
    return JSONResponse({"ok": not stale}, 503 if stale and time.time() - fleet.started > 600 else 200)


@app.get("/")
def index(): return FileResponse(STATIC / "index.html")


@app.get("/report")
def report(): return FileResponse(STATIC / "report.html")


@app.get("/cables.json")
def cables(): return FileResponse(ROOT / "data" / "cables.json", headers={"Cache-Control": "public, max-age=604800"})


app.mount("/static", StaticFiles(directory=STATIC), name="static")

CSP = ("default-src 'self'; script-src 'self'; worker-src blob:; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: https://*.openseamap.org https://geo.vliz.be https://*.basemaps.cartocdn.com https://planetarycomputer.microsoft.com https://commons.wikimedia.org https://upload.wikimedia.org; "
       "connect-src 'self' https://*.cartocdn.com https://basemaps.cartocdn.com https://*.openseamap.org https://geo.vliz.be https://*.open-meteo.com https://ais.openwaters.io https://planetarycomputer.microsoft.com; font-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")


class Edge:
    """Security headers, cache policy and an outbound byte count (the free tier has a monthly allowance)."""

    def __init__(self, app): self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http": return await self.app(scope, receive, send)
        path = scope["path"]

        async def out(m):
            if m["type"] == "http.response.start":
                h = m["headers"] = list(m.get("headers", []))
                have = {k.lower() for k, _ in h}
                h += [(b"content-security-policy", CSP.encode()), (b"x-content-type-options", b"nosniff"), (b"referrer-policy", b"same-origin"),
                      (b"strict-transport-security", b"max-age=31536000")]
                if b"cache-control" not in have:
                    h.append((b"cache-control", b"public, max-age=31536000, immutable" if path.startswith("/static/vendor/") else b"no-cache" if not path.startswith("/api") else b"no-store"))
                egress["n"] += 400
            elif m["type"] == "http.response.body": egress["n"] += len(m.get("body", b""))
            await send(m)
        # Bodies are read into memory before the sign-in check, so limit them here. Browsers always state a length.
        have = dict(scope["headers"])
        n = have.get(b"content-length", b"0")
        if b"transfer-encoding" in have or not n.isdigit() or int(n) > MAX_BODY:
            return await JSONResponse({"detail": "Request too large"}, 413, {"Connection": "close"})(scope, receive, out)
        await self.app(scope, receive, out)


app.add_middleware(GZipMiddleware, minimum_size=800, compresslevel=5)
app.add_middleware(Edge)


@app.exception_handler(RequestValidationError)
async def invalid(request: Request, exc: RequestValidationError):
    """Never repeats what was sent: it can hold a password, be huge, or not be valid JSON."""
    return JSONResponse({"detail": [{k: e[k] for k in ("type", "loc", "msg")} for e in exc.errors()]}, 422)


@app.exception_handler(Exception)
async def crash(request: Request, exc: Exception):
    log.exception("unhandled error on %s", request.url.path, exc_info=exc)
    return JSONResponse({"detail": "Internal error"}, 500)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", 8000)), proxy_headers=True, forwarded_allow_ips="127.0.0.1", access_log=False)
