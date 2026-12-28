"""Shortest way by sea between two points, on the coarse shoreline raster (0.2 degree cells) with the canals and narrow straits added by hand.

Within about 10% of published distances, usually closer. It knows nothing of traffic lanes, depth, ice, war risk or canal bookings: an estimate, not a passage plan."""

import heapq
import threading
from array import array
from functools import lru_cache
from math import cos, radians

from ontology.geo import _SHORE, nm, shore_nm

W, H = 1800, 900
MAX_CELLS = 450_000             # stop searching beyond this many cells: about three seconds on the server
_busy = threading.Lock()        # one search at a time: each needs about 10 MB of scratch memory

# Passages narrower than a cell: name, ends, length NM, (longest, widest, deepest) ship that fits, None = no practical limit.
# Limits: Panama Canal Authority (Neopanamax locks), Suez Canal Authority (20.1 m draught), Kiel Canal (235 x 32.5 m, 9.5 m).
PASSAGES = [("Suez Canal", (31.5, 32.35), (29.75, 32.5), 105, (400, 77.5, 20.1)), ("Panama Canal", (9.5, -79.95), (8.7, -79.45), 50, (366, 51.3, 15.2)),
            ("Kiel Canal", (53.95, 8.7), (54.5, 10.3), 62, (235, 32.5, 9.5)), ("Bosphorus", (40.9, 28.9), (41.35, 29.2), 30, None), ("Dardanelles", (39.95, 26.0), (40.5, 27.0), 55, None),
            ("Kerch Strait", (44.9, 36.5), (45.6, 36.6), 45, None), ("Strait of Messina", (37.9, 15.45), (38.45, 15.6), 34, None), ("Oresund", (56.2, 12.4), (55.3, 12.7), 58, (400, 60, 8))]


@lru_cache(1)
def _sea() -> bytes:
    """1 where a 0.2 degree cell has open water, 2 where it is also well clear of land."""
    out = bytearray(W * H)
    for r in range(H):
        a, b = _SHORE[r * 7200:r * 7200 + 3600], _SHORE[r * 7200 + 3600:r * 7200 + 7200]
        best = [max(x) for x in zip(a[::2], a[1::2], b[::2], b[1::2])]
        out[r * W:r * W + W] = bytes(2 if x >= 6 else 1 if x else 0 for x in best)
        lat = 89.9 - r / 5
        if lat > 68:                    # the Northern Sea Route and the Northwest Passage are not ordinary merchant routes
            for k in range(W):
                lon = k / 5 - 179.9
                if lat > 72 and lon > 95 or lat > 74.5 and lon > 60 or lon < -95 and lat > 71.5: out[r * W + k] = 0
    return _open(out)


def _open(sea) -> bytes:
    """Drops harbours and inlets the raster cuts off from the sea: a port placed in one could never be reached, and proving that means searching everything."""
    boss, runs, above = [], [], []          # stretches of water in each row, joined to those they touch in the row above

    def top(i):
        while boss[i] != i: boss[i] = boss[boss[i]]; i = boss[i]
        return i
    for r in range(H):
        row, here, k = sea[r * W:r * W + W].replace(b"\2", b"\1"), [], 0
        while (k := row.find(1, k)) >= 0:
            e = row.find(0, k); e = W if e < 0 else e
            i = len(boss); boss.append(i); here.append((k, e, i)); runs.append((r, k, e, i))
            for a, b, j in above:
                if a < e and b > k: boss[top(j)] = top(i)
            k = e
        if here and here[0][0] == 0 and here[-1][1] == W: boss[top(here[0][2])] = top(here[-1][2])      # the date line
        above = here
    size, ends = {}, {_snap(*x, sea=sea) for p in PASSAGES for x in p[1:3]}
    for r, k, e, i in runs: size[top(i)] = size.get(top(i), 0) + e - k + sum(1e6 for c in ends if r * W + k <= c < r * W + e)
    for r, k, e, i in runs:
        if size[top(i)] < 150: sea[r * W + k:r * W + e] = bytes(e - k)          # the Caspian is larger than this; the Sea of Marmara is kept for its straits
    return bytes(sea)


def _cell(lat, lon): return min(H - 1, max(0, int((90 - lat) * 5))) * W + int((lon + 180) * 5) % W


def _at(c): return 89.9 - (c // W) / 5, (c % W) / 5 - 179.9


def _snap(lat, lon, reach=9, sea=None) -> int | None:
    """Nearest cell with water: ports sit on land cells, some of them well up a river."""
    sea, c = sea or _sea(), _cell(lat, lon)
    if sea[c]: return c
    r, k, best = c // W, c % W, None
    for i in range(-reach, reach + 1):
        for j in range(-reach, reach + 1):
            q = (r + i) * W + (k + j) % W
            if 0 <= r + i < H and sea[q] and (best is None or (d := nm(lat, lon, *_at(q))) < best[0]): best = (nm(lat, lon, *_at(q)), q)
    return best and best[1]


def _links(ship):
    """{cell: [(cell, NM, name)]} for the passages this ship fits through."""
    out = {}
    for name, a, b, length, most in PASSAGES:
        if ship and most and any(x and x > m for x, m in zip(ship, most)): continue
        i, j = _snap(*a), _snap(*b)
        out.setdefault(i, []).append((j, length, name)); out.setdefault(j, []).append((i, length, name))
    return out


def _search(start, goal=None, limit=1e9, ship=None):
    """Cost-to-reach array from start, by A* towards goal, or outwards to `limit` NM when there is no goal. (array, parents) or None."""
    sea, links = _sea(), _links(ship)
    g, came = array("f", [1e9]) * (W * H), array("i", [-1]) * (W * H)
    east = [12 * cos(radians(89.9 - r / 5)) for r in range(H)]
    end = _at(goal) if goal is not None else None
    # 1.12: a grid path is up to 8% longer than a straight line, and the rest keeps the search narrow. Lengths stay within a few percent of published ones (see tests)
    ahead = (lambda c: 1.12 * nm(*_at(c), *end)) if end else (lambda c: 0.0)
    g[start], heap, n, done = 0, [(ahead(start), start)], 0, bytearray(W * H)
    while heap:
        _, c = heapq.heappop(heap)
        if done[c]: continue
        done[c] = 1; n += 1
        if c == goal: return g, came
        here = g[c]
        if here > limit: break
        if n > MAX_CELLS: return None if end else (g, came)
        r, k = divmod(c, W)
        dx = east[r]; dd = (dx * dx + 144) ** .5
        lf, rt = r * W + (k - 1) % W, r * W + (k + 1) % W
        steps = [(lf, dx), (rt, dx)]
        for s in (-W, W):
            if 0 <= c + s < W * H:
                steps.append((c + s, 12))
                if sea[c + s]:              # no cutting corners across land
                    if sea[lf]: steps.append((lf + s, dd))
                    if sea[rt]: steps.append((rt + s, dd))
        for q, d in steps:
            if sea[q] and not done[q] and (t := here + d * (1 if sea[q] == 2 else 1.1)) < g[q]:
                g[q] = t; came[q] = c
                heapq.heappush(heap, (t + ahead(q), q))
        for q, d, _ in links.get(c, ()):
            if not done[q] and here + d < g[q]:
                g[q] = here + d; came[q] = c
                heapq.heappush(heap, (g[q] + ahead(q), q))
    return (g, came) if goal is None else None


def _clear(a, b) -> bool:
    """Whether the straight line between two points stays on water."""
    dlon = (b[1] - a[1] + 180) % 360 - 180
    n = max(1, int(max(abs(b[0] - a[0]), abs(dlon)) * 12))
    return all(shore_nm(a[0] + (b[0] - a[0]) * i / n, (a[1] + dlon * i / n + 180) % 360 - 180) for i in range(1, n))


@lru_cache(256)
def _route(a, b, ship):
    if a == b: return [], ()
    with _busy: r = _search(a, b, ship=ship)
    if not r: return None
    came, path = r[1], [b]
    while path[-1] != a: path.append(came[path[-1]])
    path.reverse()
    links, legs, via, i = _links(ship), [], [], 0
    jump = {i: name for i, (p, q) in enumerate(zip(path, path[1:])) for c, _, name in links.get(p, ()) if c == q and abs(p - q) not in (1, W, W - 1, W + 1)}
    out = [_at(path[0])]
    while i < len(path) - 1:
        if i in jump: via.append(jump[i]); i += 1
        else:
            stop = min((k for k in jump if k > i), default=len(path) - 1)
            step = min(stop, i + 160)
            while step > i + 1 and (step - i > 160 or not _clear(_at(path[i]), _at(path[step]))): step = i + max(1, (step - i) * 3 // 4)
            i = step
        out.append(_at(path[i]))
    return out, tuple(via)


def route(lat, lon, to_lat, to_lon, ship=None) -> dict | None:
    """{nm, path: [[lat, lon]], via: [passage names]} or None when no way was found. ship: (length, beam, draught) to judge the canals."""
    a, b = _snap(lat, lon), _snap(to_lat, to_lon)
    direct = nm(lat, lon, to_lat, to_lon)
    if direct < 15 or a is None or b is None: return {"nm": round(direct), "path": [[lat, lon], [to_lat, to_lon]], "via": []} if direct < 15 else None
    r = _route(a, b, ship)
    if not r: return None
    mid, via = r
    path = [(lat, lon), *mid[1:-1], (to_lat, to_lon)]
    total, canals = 0.0, {frozenset((_at(_snap(*x[1])), _at(_snap(*x[2])))): x[3] for x in PASSAGES if x[0] in via}
    for p, q in zip(path, path[1:]): total += canals.get(frozenset((p, q)), nm(*p, *q))
    return {"nm": round(max(direct, total)), "path": [[round(x, 2), round(y, 2)] for x, y in path], "via": list(via)}


def reach(lat, lon, limit):
    """Sea distances from a port to everything within `limit` NM: (distance(lat, lon) -> NM or None, way(lat, lon) -> [(lat, lon)] to the port), or None."""
    a = _snap(lat, lon)
    if a is None: return None
    with _busy: g, came = _search(a, limit=limit)

    def distance(la, lo):
        c = _snap(la, lo, 3)
        return None if c is None or g[c] > limit else max(g[c] * .96, nm(la, lo, lat, lon))     # .96: grid steps are a little long

    def way(la, lo):
        c, out = _snap(la, lo, 3), []
        while c is not None and c != -1 and len(out) < 6000: out.append(_at(c)); c = came[c]
        return out
    return distance, way
