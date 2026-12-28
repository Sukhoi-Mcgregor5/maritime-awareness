"""Satellite sensor facts: where the radar looks, and why moving ships appear beside their wakes.

Orbit figures are from ESA's Sentinel-1 product specification: altitude about 693 km, inclination 98.18 degrees.
"""

from math import asin, atan2, cos, degrees, hypot, radians, sin

from ontology.geo import dead_reckon, nm

M = 1852.0
RADAR, OPTICAL = "sentinel-1-grd", "sentinel-2-l2a"
ALTITUDE, EARTH = 693e3, 6371e3
V_SAT, V_GROUND, V_SPIN, INCLINATION = 7590.0, 6766.0, 465.0, 98.18      # m/s along the orbit, over the ground, Earth's surface at the equator
GHOST_M = (3800, 6700)          # azimuth ambiguities: wavelength x range x pulse rate / (2 x speed), for the three IW sub-swaths
# Sentinel-2 scene classification values that hide the sea: shadow, medium and high cloud, cirrus
CLOUD = (3, 8, 9, 10)


def metres(lat1, lon1, lat2, lon2) -> float: return nm(lat1, lon1, lat2, lon2) * M


def offset(lat, lon, bearing, m): return dead_reckon(lat, lon, bearing, m / M)


def nominal(lat: float, ascending: bool) -> float:
    """Direction of the satellite's path over the ground at this latitude, Earth's rotation included."""
    az = asin(max(-1, min(1, cos(radians(INCLINATION)) / cos(radians(lat)))))
    north = V_GROUND * cos(az) * (1 if ascending else -1)
    return degrees(atan2(V_GROUND * sin(az) - V_SPIN * cos(radians(lat)), north)) % 360


def heading(scene: dict) -> float:
    """Flight direction as seen in the picture: the bearing of the scene's side edges, hundreds of kilometres from the satellite's own path."""
    if "heading" in scene: return scene["heading"]
    ring = scene["ring"]
    guess, best = nominal(sum(p[1] for p in ring) / len(ring), scene["ascending"]), (0, 0)
    for a, b in zip(ring, ring[1:]):
        x, y = (b[0] - a[0]) * cos(radians(a[1])), b[1] - a[1]
        off = (degrees(atan2(x, y)) - guess + 90) % 180 - 90           # an edge may be drawn in either direction
        if abs(off) < 20: best = max(best, (hypot(x, y), off))
    scene["heading"] = (guess + best[1]) % 360
    return scene["heading"]


def ground_range(scene: dict, lat: float, lon: float) -> float:
    """Metres from the point under the satellite to this place. The radar looks right, so the scene's near edge is on its left."""
    h, k = radians(heading(scene) + 90), cos(radians(lat))
    near = min(((p[0] - lon) * k * sin(h) + (p[1] - lat) * cos(h)) * 111320 for p in scene["ring"])
    return (212e3 if scene["mode"] == "EW" else 344e3) - near          # the near edge is seen at 18.9 (EW) or 29.1 (IW) degrees from the vertical


def shift(scene: dict, lat: float, lon: float, sog: float | None, cog: float | None) -> tuple[float, float]:
    """(bearing, metres) by which a moving ship is displaced in a radar image: motion towards the radar moves it along the flight path."""
    if not sog or cog is None: return 0.0, 0.0
    g, track = ground_range(scene, lat, lon), heading(scene)
    away = sog * M / 3600 * cos(radians(cog - track - 90))
    m = -away * g * (1 + ALTITUDE / EARTH) / V_SAT
    return (track if m >= 0 else (track + 180) % 360), abs(m)


def along(scene: dict, a: tuple, b: tuple) -> tuple[float, float]:
    """Separation of two places as (along the flight path, across it), in metres."""
    h, k = radians(heading(scene)), cos(radians(a[0]))
    x, y = (b[1] - a[1]) * k * 111320, (b[0] - a[0]) * 111320
    return x * sin(h) + y * cos(h), x * cos(h) - y * sin(h)


def edge(scene: dict, lat: float, lon: float) -> float:
    """Metres to the nearer side of a radar scene. The published outline can reach several kilometres beyond the real picture there."""
    h, k = radians(heading(scene) + 90), cos(radians(lat))
    across = [((p[0] - lon) * k * sin(h) + (p[1] - lat) * cos(h)) * 111320 for p in scene["ring"]]
    return min(-min(across), max(across))
