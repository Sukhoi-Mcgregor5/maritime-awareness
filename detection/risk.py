"""Explainable vessel risk score: every point comes from a named factor."""

import time

from config import settings
from ontology.models import flag_of, valid_imo

LISTING = {"sanction": (70, "Sanctioned vessel"), "mare.shadow": (50, "Listed as shadow fleet"),
           "poi": (15, "Listed as entity of interest"), "mare.detained": (12, "Port-state detention on record"),
           "reg.warn": (12, "Regulatory warning on record")}
EVENTS = {"dark": (15, "AIS gap in last 30 days"), "sts": (15, "Possible ship-to-ship transfer in last 30 days"),
          "identity": (15, "Identity change in last 30 days"), "jump": (10, "Position anomaly in last 30 days"),
          "cable": (10, "Slow over cable corridor in last 30 days"), "loiter": (5, "Loitering in last 30 days"),
          "absent": (20, "Satellite did not find it at its reported position"), "draught": (15, "Draught changed at sea in last 30 days"),
          "deviation": (5, "Route deviation in last 30 days")}
WATCH_FLAGS = set(settings.watch_flags.split(","))


def score(v, listing: dict | None = None, exposure: dict | None = None):
    """(0-100, [[points, reason], ...])"""
    f, now = [], time.time()
    if listing:
        tags = listing["risk"].split(";")
        firm = listing["match"] != "mmsi"
        for t in tags:
            if t in LISTING:
                p, why = LISTING[t]
                f.append([p if firm else p // 2, why + ("" if firm else " (MMSI match only, unconfirmed)")])
    if exposure and not (listing and "sanction" in listing["risk"].split(";")): f.append([exposure["points"], exposure["reason"]])
    flag = flag_of(v.mmsi)
    if flag in WATCH_FLAGS:
        f.append([10, f"Flag on watch list ({flag})"])
    if v.type in (1, 2) and v.static_ts and v.klass == "A":
        if not v.imo: f.append([5, "No IMO number broadcast"])
        elif not valid_imo(v.imo): f.append([10, "Invalid IMO number broadcast"])
    for k, ts in (v.events or {}).items():
        if k in EVENTS and now - ts < 30 * 86400:
            f.append(list(EVENTS[k]))
    f.sort(key=lambda x: -x[0])
    return min(100, sum(x[0] for x in f)), f
