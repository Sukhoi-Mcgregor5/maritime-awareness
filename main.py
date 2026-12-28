"""Maritime domain awareness: one process holding the live picture, the detectors and the API."""

import asyncio
import logging
import os
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import anyio.to_thread
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.gzip import GZipMiddleware

from api import analyst, assess, auth, data, links, reply, signals, space, voyage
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
MAX_BODY, SMALL, HELD = 1 << 20, 1 << 14, 8 << 20       # bytes: one request, one that always gets in, and all larger ones together
# Two CPUs and 440 MB: requests that work hard run one at a time, those that wait for other services may take six of the sixteen threads.
HEAVY = re.compile(r"/api/(?:replay|voyage/arrivals|.+\.csv)$")
SLOW = re.compile(r"/api/(?:vessels/\d+(?:/track)?|space/\d+|assess/\d+|links/\d+|voyage/\d+|search|webhooks/\d+/test)$")
EACH, WAIT = 40, 45                                     # open requests of one address, and seconds a request may queue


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
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(14, "job"))      # two CPUs would give 6: fewer than the long jobs that can overlap, so saving and alerts would wait for them
    if not db.read("SELECT 1 FROM users") and (pw := os.environ.get("ADMIN_PASSWORD")):
        db.write("INSERT INTO users VALUES('admin','admin',?,?)", (auth.hash_password(pw), int(time.time())))
    geoip.load()
    fleet.load()
    fleet.engine = Engine(fleet)
    fleet.engine.load()
    jobs = [fleet.engine.run(), fleet.engine.writer(), every(600, save, 600), every(3600, housekeeping, 900), every(900, fleet.record_stats, 240)]
    if settings.live_feeds:
        follow = lambda: list(fleet.watch)[:10]
        jobs += [every(3600, listings, 2, retry=600), every(1800, hazards, 5, retry=300), every(86400, locations, 15, retry=3600), openwaters.stream(list(CHOKEPOINTS.values()), follow, *fleet.feed("Chokepoints"), fleet.watch_changed),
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
async def healthz():
    """Asks for a restart only when one can help: feeds that claim to be up and yet deliver nothing. When the services themselves are
    down, restarting every few minutes would lose working state and repeat the very requests they are refusing. Needs no worker thread."""
    stale = not fleet.last_msg or time.time() - fleet.last_msg > 1500
    return JSONResponse({"ok": not stale}, 503 if stale and fleet.connected and time.time() - fleet.started > 600 else 200)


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
    """Security headers, cache policy, an outbound byte count (the free tier has a monthly allowance), and limits on what one visitor can occupy."""

    def __init__(self, app):
        self.app, self.held, self.open = app, 0, Counter()
        self.heavy, self.slow = asyncio.Semaphore(1), asyncio.Semaphore(6)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http": return await self.app(scope, receive, send)
        path, lane, mine = scope["path"], None, None

        async def out(m):
            nonlocal lane
            if lane: lane.release(); lane = None            # the work is done; a slow reader must not keep others waiting
            if m["type"] == "http.response.start":
                h = m["headers"] = list(m.get("headers", []))
                have = {k.lower() for k, _ in h}
                h += [(b"content-security-policy", CSP.encode() if not path.startswith("/api/") else b"default-src 'none'; frame-ancestors 'none'"), (b"x-content-type-options", b"nosniff"), (b"referrer-policy", b"same-origin"),
                      (b"strict-transport-security", b"max-age=31536000")]
                if b"cache-control" not in have:
                    h.append((b"cache-control", b"public, max-age=31536000, immutable" if path.startswith("/static/vendor/") else b"no-cache" if not path.startswith("/api") else b"no-store"))
                egress["n"] += 400
            elif m["type"] == "http.response.body": egress["n"] += len(m.get("body", b""))
            await send(m)
        # Bodies are read into memory before the sign-in check, so limit them here. Browsers always state a length.
        refuse = lambda code, why: JSONResponse({"detail": why}, code, {"Connection": "close", "Retry-After": "10"})(scope, receive, out)
        have, who = dict(scope["headers"]), (scope.get("client") or ("?",))[0]
        n = have.get(b"content-length", b"0")
        if b"transfer-encoding" in have or not n.isdigit() or len(n) > 9 or int(n) > MAX_BODY: return await refuse(413, "Request too large")
        n = int(n) if int(n) > SMALL else 0
        if self.held + n > HELD: return await refuse(503, "The server is busy. Try again in a few seconds.")
        if self.open[who] >= EACH and path != "/healthz": return await refuse(429, "Too many requests at once. Try again in a few seconds.")
        reply.packs.set(b"gzip" in have.get(b"accept-encoding", b""))
        self.held += n; self.open[who] += 1

        async def body():
            """The request, which must arrive within half a minute; once it has, its bytes are no longer counted."""
            nonlocal n
            if not waiting: return await receive()
            try: m = await asyncio.wait_for(receive(), max(.1, until - time.monotonic()))
            except TimeoutError: return {"type": "http.disconnect"}
            if m["type"] != "http.request" or not m.get("more_body"): waiting.clear(); self.held -= n; n = 0
            return m
        waiting, until = [True], 0
        try:
            if want := self.heavy if HEAVY.match(path) else self.slow if SLOW.match(path) else None:
                if want is self.heavy:
                    if self.open[who, "heavy"] >= 3: return await refuse(429, "Your earlier requests of this kind are still being worked on.")
                    mine = who, "heavy"; self.open[mine] += 1
                try: await asyncio.wait_for(want.acquire(), WAIT)
                except TimeoutError: return await refuse(503, "The server is busy. Try again in a few seconds.")
                lane = want
            until = time.monotonic() + 30
            await self.app(scope, body, out)
        finally:
            if lane: lane.release()
            self.held -= n; self.open[who] -= 1
            if mine: self.open[mine] -= 1
            self.open -= Counter()                          # drops the zeros


app.add_middleware(GZipMiddleware, minimum_size=800, compresslevel=5)
app.add_middleware(Edge)


@app.exception_handler(RequestValidationError)
async def invalid(request: Request, exc: RequestValidationError):
    """Never repeats what was sent: it can hold a password, be huge, or not be valid JSON."""
    return JSONResponse({"detail": [{k: e[k] for k in ("type", "loc", "msg")} for e in exc.errors()]}, 422)


@app.exception_handler(OverflowError)
async def huge(request: Request, exc: OverflowError):
    """A number in the address that no ship or record can have."""
    return JSONResponse({"detail": "Number out of range"}, 422)


@app.exception_handler(Exception)
async def crash(request: Request, exc: Exception):
    log.exception("unhandled error on %s", request.url.path, exc_info=exc)
    return JSONResponse({"detail": "Internal error"}, 500)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=os.environ.get("HOST", "127.0.0.1"), port=int(os.environ.get("PORT", 8000)), proxy_headers=True, forwarded_allow_ips="127.0.0.1", access_log=False,
                timeout_graceful_shutdown=15)         # an open analyst answer must not eat the minute systemd allows for saving
