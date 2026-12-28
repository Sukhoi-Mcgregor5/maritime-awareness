"""What is normal where: how reliably moving ships are heard, and where ships usually stop.

Learned from the traffic itself. A silence only means something where ships are normally heard, and a stop
only means something where ships do not normally stop. Counts fade by 5 % a day, so new receivers and moved
anchorages are picked up within weeks. Cells exist only where ships are, a few thousand in all."""

import json
import struct
import zlib
from collections import defaultdict
from math import log

SLOT = 900            # the area feeds deliver one snapshot every 15 minutes
KEEP = 28             # slots of live counts kept: seven hours
FADE = .95


def rcell(lat, lon):
    """Reception cell, 0.25 degrees."""
    return int((lat + 90) * 4) * 1440 + int((lon + 180) * 4) % 1440


def scell(lat, lon):
    """Stopping cell, 0.05 degrees (3 NM)."""
    return int((lat + 90) * 20) * 7200 + int((lon + 180) * 20) % 7200


class Baseline:
    def __init__(self):
        self.rx: dict[int, list] = {}                     # cell -> [slots heard, slots missed, ships lost] for ships under way
        self.stops: dict[int, float] = {}                 # cell -> stops of an hour or more
        self.hits = defaultdict(dict)                     # slot -> {cell: ships under way heard}
        self.over = defaultdict(dict)                     # slot -> {cell: ships that should have been heard and were not}
        self.slots = 0.0                                  # how much has been learned

    # ---------------------------------------------------------------- learning
    def moved(self, prev, lat, lon, now):
        """A ship under way was heard again. prev: (ts, lat, lon) of the report before, also under way, or None."""
        k, c = now // SLOT, rcell(lat, lon)
        if prev and prev[0] // SLOT == k: return
        self.rx.setdefault(c, [0, 0, 0])[0] += 1
        self.slots += 1
        h = self.hits[k]; h[c] = h.get(c, 0) + 1
        if prev and 1 < (n := k - prev[0] // SLOT) <= 24:
            for i in range(1, n):
                self.rx.setdefault(rcell(prev[1] + (lat - prev[1]) * i / n, prev[2] + (lon - prev[2]) * i / n), [0, 0, 0])[1] += 1

    def lost(self, lat, lon): self.rx.setdefault(rcell(lat, lon), [0, 0, 0])[2] += 1

    def stopped(self, lat, lon): c = scell(lat, lon); self.stops[c] = self.stops.get(c, 0) + 1

    def prune(self, now):
        for d in (self.hits, self.over):
            for k in [k for k in d if k < now // SLOT - KEEP]: del d[k]

    def fade(self):
        self.rx = {c: x for c, v in self.rx.items() if sum(x := [round(n * FADE, 3) for n in v]) >= .5}
        self.stops = {c: x for c, n in self.stops.items() if (x := round(n * FADE, 3)) >= .3}
        self.slots *= FADE

    # ---------------------------------------------------------------- asking
    def usual(self, lat, lon) -> float:
        """Share of 15-minute slots in which a ship under way here is normally heard (0.5 where nothing is known)."""
        h, m, _ = self.rx.get(rcell(lat, lon), (0, 0, 0))
        return (h + 2) / (h + m + 4)

    def loss(self, lat, lon) -> float:
        """How often a report from here is the last one for a long time: high at the edge of reception."""
        h, n = 0, 0
        for i in (-.25, 0, .25):
            for j in (-.25, 0, .25):
                r = self.rx.get(rcell(lat + i, lon + j))
                if r: h += r[0]; n += r[2]
        return (n + 1) / (h + 50)

    def surprise(self, path, me=1) -> tuple[float, int, int]:
        """(unlikeliness of being missed at every one of these [(slot, lat, lon)], ships heard there then, ships missed there then)"""
        s = heard = missed = 0
        for k, la, lo in path:
            c = rcell(la, lo)
            h, o = self.hits[k].get(c, 0) if k in self.hits else 0, max(0, (self.over[k].get(c, 0) if k in self.over else 0) - me)
            p = (h + 3 * self.usual(la, lo)) / (h + o + 3)
            s -= log(1 - min(.95, p)); heard += h; missed += o
        return s, heard, missed

    def waiting(self, lat, lon) -> float:
        """Stops seen within about 3 to 6 NM: an anchorage, port approach or offshore field has many."""
        return sum(self.stops.get(scell(lat + i, lon + j), 0) for i in (-.05, 0, .05) for j in (-.05, 0, .05))

    # ---------------------------------------------------------------- storage: about 20 bytes a cell before compression
    def dump(self) -> bytes:
        head = json.dumps({"rx": len(self.rx), "stops": len(self.stops), "slots": self.slots}).encode()
        return zlib.compress(struct.pack("<I", len(head)) + head + b"".join(struct.pack("<Ifff", c, *v) for c, v in self.rx.items())
                             + b"".join(struct.pack("<If", c, n) for c, n in self.stops.items()))

    def restore(self, blob):
        b = zlib.decompress(blob)
        n = struct.unpack("<I", b[:4])[0]; head, at = json.loads(b[4:4 + n]), 4 + n
        mid = at + 16 * head["rx"]
        self.rx = {c: v for c, *v in struct.iter_unpack("<Ifff", b[at:mid])}
        self.stops = dict(struct.iter_unpack("<If", b[mid:mid + 8 * head["stops"]]))
        self.slots = head["slots"]
