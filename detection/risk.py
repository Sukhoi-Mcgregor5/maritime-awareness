"""Explainable vessel risk score: every point comes from a named factor.

What a ship is (a sanctions listing, an owner) can reach the top. What it did can only reach the middle, because every
single behaviour has ordinary explanations: it is worth less when weak, fades with age and is capped as a whole."""

import time

from config import settings
from ontology.models import flag_of, valid_imo

LISTING = {"sanction": (70, "Sanctioned vessel"), "mare.shadow": (50, "Listed as shadow fleet"),
           "poi": (15, "Listed as entity of interest"), "mare.detained": (12, "Port-state detention on record"),
           "reg.warn": (12, "Regulatory warning on record")}
EVENTS = {"dark": (12, "AIS gap"), "sts": (12, "Possible ship-to-ship transfer"), "identity": (15, "Identity change"), "jump": (8, "Position anomaly"),
          "cable": (10, "Unusual movement over a cable"), "loiter": (6, "Loitering away from waiting areas"), "absent": (18, "Satellite did not find it at its reported position"),
          "draught": (10, "Draught changed at sea"), "deviation": (6, "Route deviation")}     # points for a medium-severity alert
STRENGTH = {1: .4, 2: 1, 3: 1.4, 4: 1.6}
FRESH, GONE = 3, 30             # days an event counts in full, and until it no longer counts
BEHAVIOUR = 30                  # most that all behaviour together can add, below the 50 that means high risk
WEAK = 10                       # most that low-severity signals alone can add
SETTLED = ("false_positive", "benign", "explained", "unverified")        # findings that take an alert out of the score
WATCH_FLAGS = set(settings.watch_flags.split(","))


def behaviour(events, grades, now):
    """[[points, reason]] of recent alerts, strongest first, within the caps."""
    out = []
    for k, ts in (events or {}).items():
        days, sev = max(0, now - ts) / 86400, (grades or {}).get(k, 2)
        if k not in EVENTS or days >= GONE: continue
        p, why = EVENTS[k]
        out.append([p * STRENGTH.get(sev, 1) * min(1, (GONE - days) / (GONE - FRESH)), f"{why}, {'today' if days < 1 else 'yesterday' if days < 2 else f'{days:.0f} days ago'}", sev])
    out.sort(key=lambda x: -x[0])
    left, kept = BEHAVIOUR if any(s > 1 for *_, s in out) else WEAK, []
    for p, why, _ in out:
        n = min(left, round(p))
        if n > 0: kept.append([n, why + (" (limited: weak or repeated signals count less)" if n < round(p) else "")]); left -= n
    return kept


def score(v, listing: dict | None = None, exposure: dict | None = None):
    """(0-100, [[points, reason], ...])"""
    f = []
    tags = listing["risk"].split(";") if listing else []
    firm = listing and listing["match"] != "mmsi"
    for t in tags:
        if t in LISTING:
            p, why = LISTING[t]
            f.append([p if firm else p // 2, why + ("" if firm else " (MMSI match only, unconfirmed)")])
    if exposure and "sanction" not in tags: f.append([exposure["points"], exposure["reason"]])
    flag = flag_of(v.mmsi)
    if flag in WATCH_FLAGS: f.append([10, f"Flag on watch list ({flag})"])
    if v.type in (1, 2) and v.static_ts and v.klass == "A":
        if v.imo:
            if not valid_imo(v.imo): f.append([8, "Invalid IMO number broadcast"])
        elif v.length >= 50: f.append([5, "No IMO number broadcast"])         # smaller ships need none
    f = sorted(f + behaviour(v.events, v.grade, time.time()), key=lambda x: -x[0])
    return min(100, sum(x[0] for x in f)), f
