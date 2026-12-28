"""Open-Meteo weather and sea state: keyless, non-commercial, under 10,000 calls a day. Blocking; call from a thread."""

import logging
import threading
import time
from collections import deque

import httpx

from config import settings
from ingestion import fetch

log = logging.getLogger("weather")
_http = httpx.Client(timeout=12, headers={"User-Agent": "maritime-awareness/2.0"})
_lock, _calls, _cache, _down = threading.Lock(), deque(), {}, {}      # _down: host -> when to try again after a failure
HOURLY, DAILY, TTL = 400, 4000, 1800
WIND = "wind_speed_10m,wind_gusts_10m,wind_direction_10m,visibility"
SEA = "wave_height,wave_period,ocean_current_velocity,ocean_current_direction"


def _get(host, path, params):
    if not settings.lookups: return None
    key, now = (host, path, tuple(sorted(params.items()))), time.time()
    with _lock:
        if (c := _cache.get(key)) and now - c[0] < TTL: return c[1]
        if now < _down.get(host, 0) <= now + 60: return None
        while _calls and now - _calls[0] > 86400: _calls.popleft()
        if len(_calls) >= DAILY or sum(1 for t in _calls if now - t < 3600) >= HOURLY: return None
        _calls.append(now)
        if len(_cache) > 400: _cache.clear()
    try:
        r = fetch.get(f"https://{host}{path}", _http, limit=1 << 20, seconds=20, params=params)
        if r.status_code in (400, 404): return None          # nothing for this place; the service itself is fine
        r.raise_for_status()
        d = r.json()
    except Exception as e:
        log.info("weather lookup failed: %s", type(e).__name__)
        _down[host] = time.time() + 60
        return None
    with _lock: _cache[key] = (now, d)
    return d


def _where(lat, lon): return {"latitude": round(lat * 4) / 4, "longitude": round(lon * 4) / 4}     # 15 NM grid, so nearby ships share an answer


def at(lat: float, lon: float) -> dict | None:
    """Now: {wind_kn, gust_kn, wind_dir, visibility_nm, wave_m, wave_s, current_kn, current_dir}; None when unavailable, single values None when unknown."""
    a = _get("api.open-meteo.com", "/v1/forecast", _where(lat, lon) | {"current": WIND, "wind_speed_unit": "kn"})
    b = _get("marine-api.open-meteo.com", "/v1/marine", _where(lat, lon) | {"current": SEA})
    if not a and not b: return None
    a, b = (a or {}).get("current") or {}, (b or {}).get("current") or {}
    scale = lambda x, k: None if x is None else round(x * k, 1)
    return {"wind_kn": a.get("wind_speed_10m"), "gust_kn": a.get("wind_gusts_10m"), "wind_dir": a.get("wind_direction_10m"), "visibility_nm": scale(a.get("visibility"), 1 / 1852),
            "wave_m": b.get("wave_height"), "wave_s": b.get("wave_period"), "current_kn": scale(b.get("ocean_current_velocity"), 1 / 1.852), "current_dir": b.get("ocean_current_direction")}


def series(lat: float, lon: float, past_days: int = 0, days: int = 5) -> list[dict]:
    """Hourly [{ts, wind_kn, gust_kn, wave_m}] from past_days ago to days ahead; [] when unavailable."""
    q = _where(lat, lon) | {"past_days": past_days, "forecast_days": days, "timeformat": "unixtime"}
    a = _get("api.open-meteo.com", "/v1/forecast", q | {"hourly": "wind_speed_10m,wind_gusts_10m", "wind_speed_unit": "kn"})
    b = _get("marine-api.open-meteo.com", "/v1/marine", q | {"hourly": "wave_height"})
    a, b = (a or {}).get("hourly") or {}, (b or {}).get("hourly") or {}
    waves = dict(zip(b.get("time", []), b.get("wave_height", [])))
    if not a: return [{"ts": t, "wind_kn": None, "gust_kn": None, "wave_m": w} for t, w in waves.items()]
    return [{"ts": t, "wind_kn": w, "gust_kn": g, "wave_m": waves.get(t)} for t, w, g in zip(a["time"], a["wind_speed_10m"], a["wind_gusts_10m"])]
