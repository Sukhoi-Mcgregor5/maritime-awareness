"""Weighs every source about a ship into one explained assessment. Plain rules, no language model, so the same facts always give the same answer.

How it reasons
- Each observation first gets a residual weight: a base from W, less what innocent context explains (many ships silent in the same
  place, distance that fits steady sailing, storms, busy anchorages), plus what makes it odd (unexplained hours, a listed partner).
- Rules add residual weights for and against each hypothesis. Correlated facts (a cargo change soon after a gap) add more than their sum.
- Strength needs both weight and variety: STRENGTH lists the net weight and the number of independent kinds of source required.
- A record (a sanctions listing) is a status, not behaviour: alone it never makes a ship more than "notable".
- Missing data lowers confidence. It never adds weight.
The weights are analyst judgement, calibrated on 3.5 days of real traffic (December 2026). They are not probabilities and are never shown as such.
"""

import json
import logging
import re
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor, wait
from difflib import SequenceMatcher
from pathlib import Path

from config import settings
from database import db
from detection import links, signals, space, voyage
from detection.risk import SETTLED
from fleet import fleet, norm
from ingestion import weather
from ontology.entities import LISTS
from ontology.geo import nearest_port, nm, shore_nm
from ontology.models import ALERT_TYPES, NAV, TYPES, Vessel, flag_of, valid_imo

log = logging.getLogger("assess")
db.ensure("""
CREATE TABLE IF NOT EXISTS board(mmsi INTEGER PRIMARY KEY, fp TEXT, level INTEGER, score REAL, data TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS board_days(day TEXT, mmsi INTEGER, level INTEGER, rank INTEGER, PRIMARY KEY(day,mmsi)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS event_weather(alert INTEGER PRIMARY KEY, wind REAL, wave REAL);
""")

LEVELS = ["routine", "notable", "suspicious", "critical"]
STRENGTH = (("strong", 7, 3), ("moderate", 4, 2), ("weak", 1.5, 1))        # name, least net weight, least kinds of source
W = {"dark": 2, "sts": 2, "jump": 2, "cable": 1.5, "loiter": .5, "draught": 2.5, "absent": 3, "deviation": 1, "identity": 2}
KIND = {"dark": "silence", "sts": "meeting", "jump": "position", "cable": "location", "loiter": "location", "draught": "cargo", "absent": "satellite", "deviation": "route", "identity": "identity"}
WINDOW = 30 * 86400
CROWD = 5                      # this many other ships doing the same thing nearby makes it the place, not the ship
GALE_KN, ROUGH_M = 34, 4       # Beaufort 8, and WMO sea state 6 ("very rough")
DSET = {"us_ofac_sdn": "US OFAC sanctions list", "us_trade_csl": "US Consolidated Screening List", "ua_war_sanctions": "Ukraine war sanctions register", "eu_sanctions_map": "EU sanctions map",
        "eu_journal_sanctions": "EU Official Journal", "eu_fsf": "EU financial sanctions", "ca_dfatd_sema_sanctions": "Canada SEMA", "ch_seco_sanctions": "Switzerland SECO", "gb_fcdo_sanctions": "UK sanctions list",
        "un_1718_vessels": "UN 1718 (North Korea) vessels", "tokyo_mou_detention": "Tokyo MoU detentions", "black_sea_mou_detention": "Black Sea MoU detentions", "abuja_mou_detention": "Abuja MoU detentions",
        "paris_mou_banned": "Paris MoU bans", "us_cbp_forced_labor": "US CBP forced labour findings"}
TITLES = {"sanctions": "Sanctions evasion", "transfer": "Covert ship-to-ship transfer", "falsification": "False position reports", "jamming": "GPS jamming in the area",
          "identity": "Identity manipulation", "cable": "Threat to cables or pipelines", "smuggling": "Smuggling pattern", "distress": "Distress or technical problem", "ordinary": "Ordinary trade"}
KINDS = {"list": "sanctions and watch lists", "ownership": "ownership records", "silence": "AIS gaps", "meeting": "meetings with other ships", "position": "position reports", "area": "other ships nearby", "location": "where it slowed or waited",
         "cargo": "draught changes", "satellite": "satellite images", "route": "route", "identity": "identity broadcasts", "voyage": "port calls", "beacon": "distress beacon"}
iso = lambda t: time.strftime("%d %b %H:%M UTC", time.gmtime(t)) if t else "unknown time"
PLURAL = {"slow pass over a cable route": "slow passes over cable routes", "period of loitering": "periods of loitering", "draught change at sea": "draught changes at sea", "satellite check that did not find it": "satellite checks that did not find it"}
plural = lambda n, w: f"{n} " + (w if n == 1 else PLURAL.get(w, w + "s"))


# ------------------------------------------------------------------ gathering
_pool = ThreadPoolExecutor(3, "assess")


def isolated(calls: dict, limit=6.0):
    """({name: result}, {name: why it failed}); one broken or slow source never stops the assessment."""
    jobs = {k: _pool.submit(f) for k, f in calls.items()}
    wait(jobs.values(), timeout=limit)
    out, bad = {}, {}
    for k, j in jobs.items():
        if not j.done(): j.cancel(); bad[k] = "took too long to answer"
        elif e := j.exception(): log.warning("%s failed: %s: %s", k, type(e).__name__, e); bad[k] = "failed to answer"
        else: out[k] = j.result()
    return out, bad


class Around:
    """What other ships did at the same place: the base rate every event is judged against."""

    def __init__(self, alerts, vessels=()):
        self.grid, self.anchored = {}, {}
        for a in alerts:
            if a["lat"] is None: continue
            self.grid.setdefault((a["type"], int(a["lat"]), int(a["lon"])), []).append(a)
            to = a["details"].get("to") if a["type"] == "jump" else None      # a jump is felt at both ends
            if to: self.grid.setdefault(("jump", int(to[0]), int(to[1])), []).append(a | {"lat": to[0], "lon": to[1]})
        for v in vessels:
            if v.nav == 1 and v.lat is not None: self.anchored.setdefault((int(v.lat), int(v.lon)), []).append((v.mmsi, v.lat, v.lon))

    def others(self, a, radius, span=7 * 86400):
        """Different ships with the same kind of alert within radius (NM) and span (s)."""
        me, seen = {a["mmsi"], a["mmsi2"]}, set()
        spots = [(a["lat"], a["lon"])] + ([tuple(a["details"]["to"])] if a["type"] == "jump" and a["details"].get("to") else [])
        for la, lo in spots:
            if la is None: continue
            for i in (-1, 0, 1):
                for j in (-2, -1, 0, 1, 2):
                    for b in self.grid.get((a["type"], int(la) + i, int(lo) + j), ()):
                        if b["mmsi"] not in me and b["mmsi"] not in seen and abs(b["ts"] - a["ts"]) < span and nm(la, lo, b["lat"], b["lon"]) <= radius: seen.add(b["mmsi"])
        return len(seen)

    def at_anchor(self, lat, lon, me, radius=6):
        return sum(1 for i in (-1, 0, 1) for j in (-1, 0, 1) for m, a, o in self.anchored.get((int(lat) + i, int(lon) + j), ()) if m != me and nm(lat, lon, a, o) <= radius)


_around, _alock = (0, None), threading.Lock()


def around(fresh=300) -> Around:
    global _around
    with _alock:
        if time.time() - _around[0] > fresh or _around[1] is None:
            rows = db.read("SELECT id,ts,type,mmsi,mmsi2,lat,lon,details FROM alerts WHERE ts>? AND type IN ('dark','jump','sts','cable','loiter')", (int(time.time()) - WINDOW,))
            for r in rows: r["details"] = json.loads(r["details"] or "{}") if r["type"] == "jump" else {}
            _around = time.time(), Around(rows, list(fleet.v.values()))
        return _around[1]


def storm(a, fetch) -> tuple | None:
    """(wind kn, wave m) at an event, kept for good because the past does not change; None when unknown."""
    r = db.read("SELECT wind,wave FROM event_weather WHERE alert=?", (a["id"],))
    if r: return r[0]["wind"], r[0]["wave"]
    age = (time.time() - a["ts"]) / 86400
    if not fetch or a["lat"] is None or age > 85: return None
    s = weather.series(a["lat"], a["lon"], past_days=int(age) + 1, days=1)
    h = min(s, key=lambda x: abs(x["ts"] - a["ts"]), default=None)
    if not h or abs(h["ts"] - a["ts"]) > 5400 or h["wind_kn"] is None and h["wave_m"] is None: return None
    db.write("INSERT OR REPLACE INTO event_weather VALUES(?,?,?)", (a["id"], h["wind_kn"], h["wave_m"]))
    return h["wind_kn"], h["wave_m"]


def alerts_of(mmsi, since):
    rows = db.read("SELECT * FROM alerts WHERE (mmsi=? OR mmsi2=?) AND ts>? ORDER BY ts DESC LIMIT 60", (mmsi, mmsi, since))
    for a in rows: a["details"] = json.loads(a["details"] or "{}")
    return rows


def state(mmsi) -> Vessel:
    if v := fleet.v.get(mmsi): return v
    from api.data import find          # ships we do not track: global network, then our database
    return find(mmsi)


def port_calls(v) -> dict:
    """The stored part of voyage.summary: that one also asks Open Waters for the ship's type code."""
    calls = voyage.calls_of(v)[0]
    return {"calls": calls, "destination": voyage.destination(v, calls)}


def gather(mmsi: int, deep=True, ctx: Around | None = None) -> dict:
    """Everything known about one ship as plain data. deep=False is the background pass: nothing leaves the server, whatever the settings, because outside allowances belong to the live feed and to people."""
    now, v = int(time.time()), state(mmsi) if deep else fleet.v[mmsi]
    m = fleet.match(v)
    alerts = alerts_of(mmsi, now - WINDOW)
    fetch = settings.lookups and deep
    calls = {"space": lambda: space.evidence(mmsi), "voyage": lambda: voyage.summary(mmsi) if deep else port_calls(v), "track": lambda: fleet.track(mmsi, now - 7 * 86400, now),
             "weather": lambda: {a["id"]: w for a in [a for a in alerts if a["type"] in ("dark", "cable", "loiter")][:6] if (w := storm(a, fetch)) is not None}}
    if v.imo and valid_imo(v.imo): calls["links"] = lambda: links.exposure(v.imo) or fleet.exposure.get(v.imo)
    if deep: calls["news"] = lambda: signals.about(v.name, v.imo or None) if len(v.name) > 3 or v.imo else []
    got, bad = isolated(calls, 8 if deep else 4)
    partners = {}
    for a in alerts:
        o = (a["mmsi2"] if a["mmsi"] == mmsi else a["mmsi"]) if a["mmsi2"] else None
        if o and o not in partners:
            w = fleet.v.get(o)
            r = [w] if w else db.read("SELECT name,length,type,imo FROM vessels WHERE mmsi=?", (o,))
            l = fleet.match(w) if w else None
            partners[o] = {"name": (w.name if w else r[0]["name"] if r else "") or f"MMSI {o}", "length": (w.length if w else r[0]["length"] if r else 0) or 0,
                           "sanctioned": bool(l and l["match"] != "mmsi" and "sanction" in l["risk"].split(";")), "shadow": bool(l and l["match"] != "mmsi" and "mare.shadow" in l["risk"]),
                           "url": l and l["url"], "exposure": fleet.exposure.get(w.imo) if w and w.imo else None}
    return {"now": now, "mmsi": mmsi, "deep": deep, "name": v.name, "imo": v.imo, "type": TYPES[v.type], "klass": v.klass, "flag": flag_of(mmsi), "length": v.length or 0, "lat": v.lat, "lon": v.lon, "sog": v.sog, "nav": v.nav,
            "ts": v.ts, "dest": v.dest, "static_ts": v.static_ts, "tracked": mmsi in fleet.v, "shore": shore_nm(v.lat, v.lon) if v.lat is not None else None, "port": nearest_port(v.lat, v.lon) if v.lat is not None else None,
            "listing": m and {k: m[k] for k in ("id", "name", "risk", "datasets", "url", "match", "imo", "aliases")}, "exposure": got.get("links"), "alerts": alerts, "partners": partners,
            "identity": db.read("SELECT id,ts,field,old,new FROM identity WHERE mmsi=? AND ts>? ORDER BY ts", (mmsi, now - 90 * 86400)),
            "twins": [r["mmsi"] for r in db.read("SELECT mmsi FROM vessels WHERE imo=? AND mmsi!=? AND ts>?", (v.imo, mmsi, now - WINDOW))] if v.imo and valid_imo(v.imo) else [],
            "track": [p[:4] for p in got.get("track") or []], "space": got.get("space") or [], "voyage": got.get("voyage") or {}, "news": got.get("news") or [], "weather": got.get("weather") or {}, "failed": bad, "around": ctx or around()}


# ------------------------------------------------------------------ judging single observations
def plain(s):
    """A name without prefixes, loading percentages and punctuation."""
    return norm(re.sub(r"^(M\.?/?[VT]\.?|F/?V|S/?Y|T\.?B\.?|MV\.?)[ .]|\d+\s?%", "", (s or "").upper()))


def rename(changes) -> dict | None:
    """The last real, lasting name change. Radio corruption, flip-flopping and display text are not renames."""
    names = [c for c in changes if c["field"] == "name"]
    if not names: return None
    new, first = names[-1]["new"], names[0]["old"]
    a, b = plain(first), plain(new)
    seen = [plain(c["new"]) for c in names[:-1]] + [a]
    if len(a) < 3 or len(b) < 3 or a.isdigit() or b.isdigit() or b in seen or a in b or b in a or SequenceMatcher(None, a, b).ratio() >= .5: return None       # misses some renames within a fleet; radio errors are far more common
    return names[-1] | {"old": first}


def imo_changes(changes) -> tuple[dict | None, bool]:
    """(a lasting change between two valid, clearly different IMO numbers, whether the number flips back and forth)"""
    c = [x for x in changes if x["field"] == "imo"]
    if not c: return None, False
    vals = [str(x["new"]) for x in c]
    flips = len(vals) > len(set(vals)) or str(c[0]["old"]) in vals
    old, new = str(c[0]["old"]), vals[-1]
    ok = all(x.isdigit() and valid_imo(int(x)) for x in (old, new)) and sum(p != q for p, q in zip(old, new)) > 2
    return (c[-1] | {"old": old} if ok and not flips else None), flips


def waiting(c) -> float | None:
    """NM across, when a merchant ship has covered real distance for over 36 h without leaving a small area."""
    t = c["track"]
    if c["type"] not in ("cargo", "tanker") or len(t) < 20 or t[-1][0] - t[0][0] < 36 * 3600: return None
    across = nm(min(p[1] for p in t), min(p[2] for p in t), max(p[1] for p in t), max(p[2] for p in t))
    return across if 3 < across < 60 and sum(nm(*p[1:3], *q[1:3]) for p, q in zip(t, t[1:])) > 2 * across else None


def unexplained(d) -> float | None:
    """Hours of a closed gap left over after sailing the distance covered at the speed it had before."""
    h, moved, sog = d.get("gap_hours"), d.get("moved_nm"), d.get("sog") or 0
    return h - moved / sog if h and moved is not None and sog >= 3 else None


def residual(a, c: Around, partner=None, wx=None, imo_flips=False, wait_nm=None, seen=()) -> tuple[float, list, list]:
    """(weight left after context, [innocent reasons], [aggravating reasons]) for one alert."""
    k, d = a["type"], a["details"]
    w, ease, odd = W.get(k, 0), [], []
    if not w: return 0, ease, odd
    if a["disposition"] in ("benign", "false_positive"): return 0, [f"An analyst reviewed it and marked it {a['disposition'].replace('_', ' ')}"], odd
    if a["disposition"] in SETTLED: return 0, [d.get("outcome") or "A later automatic check found an ordinary explanation" if a["disposition"] == "explained" else d.get("outcome") or "A later automatic check could not verify it"], odd
    if k == "dark":
        n = c.others(a, 40)
        if n >= CROWD: w -= 1.5; ease.append(f"{n} other ships also dropped out within 40 NM that week, which points to patchy reception")
        elif n >= 2: w -= .5; ease.append(f"{n} other ships also dropped out nearby that week")
        h, moved, lost = d.get("gap_hours"), d.get("moved_nm"), unexplained(d)
        if lost is not None:
            if lost <= max(2, h * .25): w -= 1; ease.append(f"It reappeared {moved:.0f} NM on after {h:.0f} h, which fits steady sailing with no long stop")
            elif lost >= 4 and not any(d.get("last_seen", a["ts"]) < t < (a["ended"] or 0) for t in seen): w += 1; odd.append(f"it covered only {moved:.0f} NM in a {h:.0f} h gap, which leaves about {lost:.0f} h unaccounted for")
        if any(d.get("last_seen", a["ts"]) < t < (a["ended"] or 0) for t in seen): w -= 1.5; ease.append("A satellite image taken during the gap shows a ship of matching size where it should have been")
    elif k == "jump":
        n = c.others(a, 40)
        if n >= 3: w = 0; ease.append(f"Positions of {n} other ships jumped in the same area that week, which points to GPS interference")
        elif n: w -= .5; ease.append(f"{plural(n, 'other ship')} also jumped nearby")
    elif k == "sts":
        n = c.others(a, 10)
        bad = partner and (partner["sanctioned"] or partner["shadow"] or partner["exposure"])
        if n >= 3: w -= 1.5; ease.append(f"{n} other ships met side by side within 10 NM, so this is a regular transfer or bunkering area")
        if partner and 0 < partner["length"] < 120: w -= .5; ease.append(f"{partner['name']} is {partner['length']} m long, a usual size for a bunker or supply tanker")
        if bad: w += 2; odd.append(f"the other ship, {partner['name']}, is {'sanctioned' if partner['sanctioned'] else 'listed as shadow fleet' if partner['shadow'] else 'linked to a sanctioned party'}")
    elif k in ("cable", "loiter"):
        n, q = c.others(a, 15), c.at_anchor(a["lat"], a["lon"], a["mmsi"])
        if n >= CROWD: w -= 1; ease.append(f"{n} other ships slowed or waited within 15 NM, so this is a common waiting area")
        if q >= 3: w -= .5; ease.append(f"{q} ships are at anchor within 6 NM")
        if k == "cable" and (d.get("distance_nm") or 0) > 1: w -= .5; ease.append(f"The charted cable is {d['distance_nm']} NM away")
    elif k == "identity":
        if a["title"].startswith("IMO number changed"):
            if imo_flips: w -= 1.5; ease.append("The number flips back and forth, typical of a unit being set up or two transmitters sharing one MMSI")
        else: w -= .5; ease.append("Two transmitters can carry one IMO number for a while after a change of flag")
    if wait_nm and k in ("dark", "cable", "loiter"): w -= 1; ease.append(f"It has stayed within {wait_nm:.0f} NM for days, going back and forth, typical of a ship waiting for a berth, orders or better weather")
    if wx and k in ("dark", "cable", "loiter", "jump"):
        if (wx[0] or 0) >= GALE_KN or (wx[1] or 0) >= ROUGH_M:
            w -= 1; ease.append("Weather at the time was severe (" + ", ".join(x for x in (wx[0] is not None and f"wind {wx[0]:.0f} kn", wx[1] is not None and f"waves {wx[1]:.1f} m") if x) + ")")
    if a["disposition"] == "confirmed": w = max(w, W[k]) + 1; odd.append("an analyst confirmed it")
    return max(0, w), ease, odd


def stack(ws):
    """Repeats matter, with diminishing returns: the full weight of the strongest, half of the next, and so on."""
    return sum(w / 2 ** i for i, w in enumerate(sorted(ws, reverse=True)[:4]))


# ------------------------------------------------------------------ the assessment
class Ledger:
    def __init__(self):
        self.ev, self.h = {}, {k: {"for": [], "against": []} for k in TITLES}

    def cite(self, i, kind, ts, text, source, url=None, basis="reported", **k):
        self.ev[i] = {"id": i, "kind": kind, "ts": ts, "text": text, "source": source, "url": url if str(url or "").startswith(("http://", "https://")) else None, "basis": basis} | k
        return i

    def add(self, key, w, text, ev, kind): self.h[key]["for" if w > 0 else "against"].append((abs(w), text, ev, kind))
    def ease(self, key, text, ev): self.h[key]["against"].append((0, text, ev, "context"))       # already taken off the weight of the event itself

    def net(self, key): return sum(x[0] for x in self.h[key]["for"]) - sum(x[0] for x in self.h[key]["against"])
    def kinds(self, key): return {x[3] for x in self.h[key]["for"] if x[0] >= 1 and x[3] != "correlation"}

    def strength(self, key):
        n, k = self.net(key), len(self.kinds(key))
        if key == "ordinary": return "strong" if n >= 3 and k >= 3 else "moderate" if n >= 2 and k >= 2 else "weak" if n >= 1 else "unsupported"
        return next((s for s, w, need in STRENGTH if n >= w and k >= need), "unsupported")


def weigh(c: dict) -> dict:
    """Pure: the same case always gives the same assessment."""
    L, now, al, who = Ledger(), c["now"], c["alerts"], c["type"] if c["type"] not in ("unknown", "other") else "ship"
    who = {"cargo": "cargo ship", "passenger": "passenger ship", "military": "military or law-enforcement ship", "pleasure": "pleasure craft", "highspeed": "high-speed craft", "service": "service craft", "fishing": "fishing vessel"}.get(who, who)
    findings, benign, gaps = [], [], []
    find = lambda w, text, ev, short="": findings.append((w, text, ev, short or text))
    if c["lat"] is not None:
        L.cite(f"FIX-{c['ts']}", "position", c["ts"], f"Last AIS report {iso(c['ts'])}: {c['lat']:.3f}, {c['lon']:.3f}" + (f", {c['sog']} kn" if c["sog"] is not None else "") + (f", status {NAV[c['nav']].lower()}" if c["nav"] in NAV else ""), "AIS", lat=c["lat"], lon=c["lon"])
    fix = [f"FIX-{c['ts']}"] if c["lat"] is not None else []

    # records: listing and ownership
    li, reviewed = c["listing"], next((a for a in al if a["type"] in ("listed", "exposure") and a["disposition"] in ("benign", "false_positive")), None)
    tags = li["risk"].split(";") if li else []
    sanctioned = shadow = False
    if li:
        names = ", ".join(DSET.get(d, d.replace("_", " ")) for d in li["datasets"].split(";")[:4])
        firm = li["match"] != "mmsi"
        e = [L.cite(f"LIST-{li['id']}", "listing", None, f"{li['name']} on {names}. Matched on " + {"imo": "IMO number", "mmsi+name": "MMSI and name"}.get(li["match"], "MMSI only, unconfirmed"), "OpenSanctions", li["url"], "reported" if firm else "inferred")]
        if reviewed: benign.append({"text": f"An analyst marked the record match {reviewed['disposition'].replace('_', ' ')}, so it adds no weight here", "evidence": e})
        elif "sanction" in tags or "mare.shadow" in tags:
            sanctioned, shadow = firm and "sanction" in tags, firm and "mare.shadow" in tags
            what = "sanctioned" if "sanction" in tags else "listed as part of the shadow fleet"
            w = (4 if "sanction" in tags else 3) if firm else 1
            text = f"The ship is {what} ({names})" + ("" if firm else ", but only the MMSI matches and those are reassigned")
            find(w, text, e, what if firm else "possible match to a listed ship"); L.add("sanctions", w, text, e, "list" if firm else "unconfirmed list")
            if firm and c["name"] and plain(c["name"]) not in {plain(n) for n in (li["name"], *(li.get("aliases") or "").split(";"))}:
                t = f"The list knows this hull as {li['name']}, but it now broadcasts the name {c['name']}"; find(1.5, t, e + fix, f"now sails as {c['name']}, listed as {li['name']}")
                L.add("identity", 1, t, e + fix, "name"); L.ease("identity", "Lists are often updated late, and ships are renamed when sold", e)
        elif "poi" in tags and firm: find(1, f"The ship is a listed entity of interest ({names})", e, "listed entity of interest"); L.add("sanctions", 1, f"Listed entity of interest ({names})", e, "list")
        if any(t in ("mare.detained", "reg.warn") for t in tags) and not (sanctioned or shadow): benign.append({"text": "It has a port-state detention or regulatory warning on record. That is about safety or paperwork, not covert behaviour", "evidence": e})
    x = c["exposure"]
    if x and not reviewed:
        e = [L.cite(f"OWN-{c['imo']}", "ownership", None, x["reason"] + (f" (path: {' > '.join(map(str, x['path']))})" if x.get("path") else ""), LISTS.get(x.get("source"), ("Ownership records",))[0], x.get("url"))]
        w = 2.5 if x["points"] >= 25 else 2 if x["points"] >= 15 else 1
        find(w, f"Ownership or management records link it to a sanctioned party: {x['reason']}", e, "ownership tie to a sanctioned party"); L.add("sanctions", w, x["reason"], e, "ownership")
    tainted = sanctioned or shadow or bool(x and not reviewed)

    # behaviour: every alert, after context
    res, by, held, _imo, flips = {}, {}, waiting(c), *imo_changes(c["identity"])
    for a in al:
        i, d = f"AIS-{a['id']}", a["details"]
        after = f". It was silent for {d['gap_hours']:.1f} h in all and reappeared {d['moved_nm']:.0f} NM away" if a["type"] == "dark" and d.get("gap_hours") and d.get("moved_nm") is not None else ""
        L.cite(i, a["type"], a["ts"], f"{ALERT_TYPES.get(a['type'], a['type'])}: {a['title']}{after}", "Automated alert on AIS" if a["type"] not in ("absent", "exposure") else "Automated alert", None, "inferred", lat=a["lat"], lon=a["lon"], alert=a["id"])
        other = c["partners"].get((a["mmsi2"] if a["mmsi"] == c["mmsi"] else a["mmsi"]) if a["mmsi2"] else None)
        if a["type"] not in W: continue
        w, ease, odd = residual(a, c["around"], other, c["weather"].get(a["id"]), flips, held, [s["ts"] for s in c["space"] if s["result"] == "confirmed"])
        res[a["id"]] = w; by.setdefault(a["type"], []).append((a, w, ease, odd, other))
        if ease: L.cite(f"CTX-{a['id']}", "context", a["ts"], ". ".join(ease), "Context check", None, "inferred", lat=a["lat"], lon=a["lon"])
        if ease and w < 1: benign.append({"text": f"{ALERT_TYPES[a['type']]} on {iso(a['ts'])}: {ease[0][0].lower() + ease[0][1:] if not ease[0].startswith('An ') and ' ' in ease[0] and not ease[0].split()[0].isupper() else ease[0]}", "evidence": [i, f"CTX-{a['id']}"]})
    evs = lambda k, least=0: [f"AIS-{a['id']}" for a, w, *_ in by.get(k, ()) if w > least]
    ctx = lambda k: [f"CTX-{a['id']}" for a, w, ease, *_ in by.get(k, ()) if ease]
    tot = {k: stack([w for _, w, *_ in v]) for k, v in by.items()}
    real = {k: [y for y in v if y[1] >= 1] for k, v in by.items()}
    why = lambda k: next((f"; {o}" for _, w, _, odd, _ in sorted(by.get(k, ()), key=lambda y: -y[1]) for o in odd), "")
    say = {"dark": "AIS gap", "sts": "possible ship-to-ship transfer", "jump": "unexplained position jump", "cable": "slow pass over a cable route", "loiter": "period of loitering", "draught": "draught change at sea", "absent": "satellite check that did not find it", "deviation": "route deviation", "identity": "identity conflict"}
    for k, rows in real.items():
        if rows and k != "loiter":
            text = f"{plural(len(rows), say[k])} not fully explained by context" + why(k) if k in ("dark", "cable") else plural(len(rows), say[k]) + why(k)
            lost = max((h for a, *_ in rows if k == "dark" and (h := unexplained(a["details"]) or 0) >= 4), default=0)
            find(tot[k], text, evs(k, .99) + ctx(k)[:2], f"AIS gap with about {lost:.0f} h unaccounted for" if lost else plural(len(rows), say[k]) if len(rows) > 1 else say[k])
    for k, keys in {"dark": ("sanctions", "smuggling"), "sts": ("transfer", "sanctions"), "jump": ("falsification",), "cable": ("cable",), "draught": ("transfer", "sanctions"), "absent": ("falsification", "sanctions"),
                    "deviation": ("sanctions", "smuggling"), "identity": ("identity",), "loiter": ("transfer", "smuggling")}.items():
        if not by.get(k): continue
        for key in keys:
            if key == "smuggling" and (c["type"] == "tanker" or c["length"] > 120): continue
            if key == "sanctions" and not tainted and k != "sts" and tot[k] < 2: continue       # ordinary noise says nothing about sanctions
            if key == "sanctions" and k == "sts" and not (tainted or any(o and (o["sanctioned"] or o["shadow"] or o["exposure"]) for *_, o in by[k])): continue
            if tot[k] > 0: L.add(key, tot[k], f"{plural(len(evs(k)), say[k])}{why(k)}", evs(k), KIND[k])
            for a, w, ease, *_ in by[k][:3]:
                if ease: L.ease(key, ease[0], [f"CTX-{a['id']}"])

    # correlation: facts that explain each other
    near = lambda p, q, h: [(a, b) for a, *_ in real.get(p, ()) for b, *_ in real.get(q, ()) if abs(a["ts"] - b["ts"]) < h * 3600]
    link = near("draught", "dark", 72) or near("draught", "sts", 72)
    if link:
        a, b = link[0]; e = [f"AIS-{a['id']}", f"AIS-{b['id']}"]
        t = f"Its draught changed within {abs(a['ts'] - b['ts']) / 3600:.0f} h of {'an AIS gap' if b['type'] == 'dark' else 'a meeting at sea'}, away from any port: consistent with moving cargo out of sight"
        find(3, t, e, "cargo change next to a " + ("gap" if b["type"] == "dark" else "meeting")); L.add("transfer", 2, t, e, "cargo"); L.add("sanctions", 1, t, e, "cargo")
    if m := near("sts", "dark", 48): L.add("transfer", 1.5, "It also went silent within two days of the meeting", [f"AIS-{m[0][1]['id']}"], "silence")
    concealed = [k for k in ("dark", "sts", "draught", "absent", "jump") if real.get(k)]
    if tainted and concealed: L.add("sanctions", 1, "A ship with adverse records also shows behaviour that can hide trade", sum((evs(k, .99) for k in concealed), []), "correlation")

    # interference or falsification
    crowd = max(((c["around"].others(a, 40), a) for a in al if a["type"] == "jump"), key=lambda y: y[0], default=(0, None))
    if crowd[0] >= 3:
        e = [f"AIS-{crowd[1]['id']}", f"CTX-{crowd[1]['id']}"] if f"CTX-{crowd[1]['id']}" in L.ev else [f"AIS-{crowd[1]['id']}"]
        t = f"{crowd[0]} other ships' positions jumped in the same area that week"
        L.add("jamming", 3, t, e, "area"); L.add("jamming", 2, "This ship's position jumped there too", e[:1], "position"); L.add("falsification", -2, t + ", so the cause is probably not this ship", e, "area")
        find(1, f"Its position jumped where {crowd[0]} other ships jumped too: consistent with GPS interference, not with this ship's conduct", e, "position affected by GPS interference")
    sat = {}
    for s in c["space"]:
        i = L.cite(f"SAT-{s['id']}", "satellite", s["ts"], f"{'Radar' if s['sensor'] == 'radar' else 'Optical'} image: " + {"confirmed": "a ship-sized object was at the reported position", "absent": "nothing ship-sized at the reported position", "cloud": "cloud hid the position"}.get(s["result"], "no clear answer") + (f". {s['note']}" if s.get("note") else ""),
                   "Copernicus Sentinel", s.get("url"), "inferred", lat=s.get("lat"), lon=s.get("lon"))
        sat.setdefault(s["result"], []).append(i)
    if sat.get("confirmed"): L.add("falsification", -3, f"Satellite images agree with its reported position ({len(sat['confirmed'])})", sat["confirmed"][:4], "satellite"); L.add("ordinary", 1.5, "Satellite images agree with its reported position", sat["confirmed"][:4], "satellite")
    if sat.get("absent") and not real.get("absent"):
        w = min(3, 1.5 * len(sat["absent"])); t = f"{plural(len(sat['absent']), 'satellite image')} showed nothing at the reported position"
        find(w, t, sat["absent"][:4], "not seen by satellite where it reported"); L.add("falsification", w, t, sat["absent"][:4], "satellite")
    if sat.get("absent") and tainted: L.add("falsification", 1, "It has adverse records, which gives a reason to hide", [k for k in L.ev if k.startswith(("LIST-", "OWN-"))], "list")

    # identity
    ch = c["identity"]
    for y in ch[-12:]: L.cite(f"ID-{y['id']}", "identity", y["ts"], f"Broadcast {y['field'].upper() if y['field'] == 'imo' else y['field']} changed from {y['old']} to {y['new']}", "AIS")
    ids = lambda f: [f"ID-{y['id']}" for y in ch[-12:] if y["field"] == f][-4:]
    if _imo:
        t = f"IMO number changed from {_imo['old']} to {_imo['new']} and stayed changed. The number belongs to the hull and should never change"
        find(3, t, [f"ID-{_imo['id']}"], "changed its IMO number"); L.add("identity", 3, t, [f"ID-{_imo['id']}"], "identity record")
    elif any(y["field"] == "imo" for y in ch): t = "The IMO number it sends flips or differs by a typing error, usual for a unit being set up or shared"; L.ease("identity", t, ids("imo")); benign.append({"text": t, "evidence": ids("imo")})
    if rn := rename(ch):
        t = f"Renamed from {rn['old']} to {rn['new']}"; w = 1.5 if tainted else 1
        find(w, t, [f"ID-{rn['id']}"], "renamed"); L.add("identity", w, t, [f"ID-{rn['id']}"], "name"); L.ease("identity", "Ships are often renamed when sold or chartered", [f"ID-{rn['id']}"])
        if tainted: L.add("sanctions", 1, t + " while under adverse records", [f"ID-{rn['id']}"], "identity")
    elif any(y["field"] == "name" for y in ch): benign.append({"text": "Name changes in its broadcasts look like radio errors, display text or two units sharing a number, not a renaming", "evidence": ids("name")})
    if c["twins"]:
        i = L.cite(f"TWIN-{c['imo']}", "identity", None, f"IMO {c['imo']} was also broadcast by MMSI {', '.join(map(str, c['twins'][:3]))} in the last 30 days", "AIS")
        L.add("identity", 1, "Another MMSI used the same IMO number", [i], "twin"); L.ease("identity", "A change of flag gives a ship a new MMSI, which is legal and common", [i])
    if tainted and L.net("identity") >= 1: L.add("identity", 1, "It has adverse records, which gives a reason to change identity", [k for k in L.ev if k.startswith(("LIST-", "OWN-"))], "list")
    if c["imo"] and not valid_imo(c["imo"]) and c["type"] in ("cargo", "tanker"): L.add("identity", .5, f"The IMO number it sends ({c['imo']}) fails its check digit", fix, "identity"); L.ease("identity", "Most invalid numbers are typing errors", fix)

    # cables
    cab = real.get("cable", [])
    if len(cab) > 1: L.add("cable", 1.5, f"It slowed over cable routes {len(cab)} separate times", evs("cable", .99), "repetition")
    if cab and near("cable", "dark", 24): L.add("cable", 1, "It went silent within a day of slowing there", evs("dark", .99), "silence")
    if cab and tainted: L.add("cable", 1, "It has adverse records", [k for k in L.ev if k.startswith(("LIST-", "OWN-"))], "list")
    if cab and not real.get("dark"): L.add("cable", -.5, "It kept transmitting while slow, which is not how a ship hides an attack", evs("cable"), "position")

    # distress
    beacon = [a for a in al if a["type"] == "distress" and a["disposition"] not in ("benign", "false_positive") and now - a["ts"] < 2 * 86400]
    if beacon:
        e = [f"AIS-{a['id']}" for a in beacon]; find(5, f"Distress beacon signal: {beacon[0]['title']}", e, "distress beacon transmitting")
        L.add("distress", 5, beacon[0]["title"], e, "beacon"); L.ease("distress", "Beacons are often set off by tests or by accident", e)
        if c["lat"] is not None and (c["shore"] or 0) >= 3: L.add("distress", 2, "It is transmitting offshore, away from a quay or workshop", fix, "position")
    if c["nav"] == 6 and now - c["ts"] < 86400:
        moving = (c["sog"] or 0) > 1
        went = len(c["track"]) > 5 and nm(*c["track"][0][1:3], c["lat"], c["lon"]) > 2        # platforms and moored hulks carry this status for years
        if not moving and not went: benign.append({"text": "It reports being aground but has not moved for as long as we have tracked it, so the status is probably left on or it is a fixed structure", "evidence": fix})
        elif not moving and c["port"] and c["port"][1] > 3: find(2, "It reports being aground and is not moving", fix, "reports being aground"); L.add("distress", 2.5, "It reports being aground and is not moving", fix, "position")
        elif moving: benign.append({"text": f"It reports being aground but moves at {c['sog']} kn, so the status is probably set wrongly", "evidence": fix})
    if c["nav"] == 2 and (c["shore"] or 0) >= 12 and (c["sog"] or 0) < 3 and now - c["ts"] < 86400: find(1.5, "It reports being not under command offshore, which can mean an engine or steering failure", fix, "not under command"); L.add("distress", 1.5, "It reports being not under command offshore", fix, "position"); L.ease("distress", "Crews also use this status while drifting on purpose", fix)

    # voyage and ordinary trade
    calls, dest = sorted((p for p in c["voyage"].get("calls") or [] if p.get("kind", "berth") == "berth" and p.get("port")), key=lambda p: -(p["arrived"] or p["left"] or 0)), c["voyage"].get("destination")
    for n, p in enumerate(calls[:8]):
        L.cite(f"CALL-{p['arrived'] or p['left'] or n}", "port", p["arrived"], f"{p['port']}: " + (f"arrived {iso(p['arrived'])}" if p["arrived"] else "arrival not seen") + (f", left {iso(p['left'])}" if p["left"] else "") + {"loaded": ", probably loaded", "unloaded": ", probably unloaded"}.get(p.get("action"), ""), "AIS track" if p.get("source") in (None, "track") else p["source"], None, "inferred", lat=p.get("lat"), lon=p.get("lon"))
    if calls: L.add("ordinary", 1, f"{plural(len(calls), 'port call')} recorded, most recently {calls[0]['port']}", [k for k in L.ev if k.startswith("CALL-")][:4], "voyage")
    if dest and dest.get("port"): L.add("ordinary", .5, f"It reports a destination that matches a real port ({dest['port']})", fix, "voyage")
    span = (c["track"][-1][0] - c["track"][0][0]) / 3600 if len(c["track"]) > 1 else 0
    if span >= 24 and not real.get("dark"): L.add("ordinary", 1, f"Tracked for {span / 24:.1f} days without an unexplained gap", fix, "position")
    if c["imo"] and valid_imo(c["imo"]) and not (_imo or rn): L.add("ordinary", 1, "Identity is consistent and the IMO number is valid", fix, "identity")
    if not li and not x: L.add("ordinary", 1, "No sanctions or watch list record matches it", fix, "list")
    elif tainted: L.add("ordinary", -2, "It has adverse records", [k for k in L.ev if k.startswith(("LIST-", "OWN-"))], "list")
    if behave := sum(tot.get(k, 0) for k in ("dark", "sts", "draught", "absent", "jump", "cable") if real.get(k)): L.add("ordinary", -min(4, behave), "Some behaviour is not explained by context", sum((evs(k, .99) for k in real), [])[:6], "behaviour")
    if tainted and not concealed and span >= 24: L.add("sanctions", -1, f"It transmitted openly for {span / 24:.1f} days with nothing that suggests hiding", fix, "position")
    for n in c["news"][:5]: L.cite(f"NEWS-{n['id']}", "news", n["ts"], n["title"] + ("" if n.get("match") == "imo" else " (matched by name only, may be another ship)"), n["source"], n.get("url"), lat=n.get("lat"), lon=n.get("lon"))
    if c["news"]:
        firm = sum(n.get("match") == "imo" for n in c["news"])
        find(1 if firm else .5, f"{plural(firm, 'news report')} {'names' if firm == 1 else 'name'} this ship by its IMO number" if firm else f"{plural(len(c['news']), 'news report')} may be about this ship, matched by name only", [k for k in L.ev if k.startswith("NEWS-")], "named in the news")

    # verdict
    st = {k: L.strength(k) for k in TITLES}
    if st["smuggling"] == "strong": st["smuggling"] = "moderate"        # AIS alone cannot show more than a pattern
    adverse = [k for k in TITLES if k not in ("ordinary", "jamming")]
    top = max(adverse, key=lambda k: (["unsupported", "weak", "moderate", "strong"].index(st[k]), L.net(k)))
    level = {"strong": 3, "moderate": 2, "weak": 1, "unsupported": 0}[st[top]]
    if level == 0 and (sanctioned or shadow): level = 1
    if level > 1 and top in ("sanctions", "identity") and not (concealed or _imo or rn): level = 1       # records alone are a status, not behaviour
    findings.sort(key=lambda f: -f[0])
    gaps = blind(c, span, sat)
    conf, conf_why = confidence(c, L, top, level, span, sat)
    name = c["name"] or f"MMSI {c['mmsi']}"
    lead = [f[3] for f in findings[:3]]
    who = ("Sanctioned " if sanctioned else "Shadow fleet " if shadow else "") + who; who = who[0].upper() + who[1:]
    rest = [s for s in lead if s not in ("sanctioned", "listed as part of the shadow fleet")]
    if level == 0: head = f"{who} with no sign of concern in the data we hold" if not rest else f"{who}: {rest[0]}, not enough to raise concern"
    elif not rest: head = f"{who}, no evasive behaviour seen"
    else: head = f"{who}: {', '.join(rest[:2])}"
    if level >= 2: head += f". Consistent with {TITLES[top].lower()}"
    ranked = sorted(TITLES, key=lambda k: (-["unsupported", "weak", "moderate", "strong"].index(st[k]), -L.net(k)))
    hyp = [{"key": k, "title": TITLES[k], "level": st[k], "support": cites(L.h[k]["for"]), "against": cites(L.h[k]["against"]), "explanation": explain(k, L, st[k]),
            "points_for": points(L.h[k]["for"]), "points_against": points(L.h[k]["against"])} for k in ranked if L.h[k]["for"] or k == "ordinary"]
    return {"mmsi": c["mmsi"], "name": c["name"], "generated": now, "headline": head, "level": LEVELS[level], "confidence": conf, "confidence_why": conf_why,
            "summary": summary(c, name, who, level, st, top, findings, benign, conf), "hypotheses": hyp,
            "findings": [{"text": t, "weight": "high" if w >= 3 else "medium" if w >= 1.5 else "low", "evidence": e} for w, t, e, _ in findings], "benign": benign[:10], "gaps": gaps,
            "actions": actions(c, st, top, level, real, sat, tainted), "evidence": sorted(L.ev.values(), key=lambda e: -(e["ts"] or 9e9)), "timeline": timeline(L.ev, now),
            "score": round(level * 100 + max(L.net(top), 0) * 5 + 5 * sum(w for rows in real.values() for _, w, *_ in rows[:4]) + 4 * any(f[1].startswith("The list knows this hull as") for f in findings) + (2 * (c["type"] == "tanker") + min(3, len(li["datasets"].split(";"))) if tainted and li else 0), 1), "top": top}


def cites(rows): return list(dict.fromkeys(e for r in rows for e in r[2]))
def points(rows): return [{"text": r[1], "evidence": r[2]} for r in sorted(rows, key=lambda r: -r[0])]


def explain(k, L, s):
    n, kinds = len(L.h[k]["for"]), [KINDS[x] for x in KINDS if x in L.kinds(k)]
    if k == "ordinary": return {"strong": "The records, identity and movements fit normal trade.", "moderate": "Mostly fits normal trade.", "weak": "Some signs of normal trade, but they do not settle it."}.get(s, "Normal trade is possible, but the points against it weigh more.")
    if k == "jamming": return "Several ships in one area lost their true position at about the same time. That is an area problem and says nothing about this ship's intent."
    if s == "unsupported": return "Too little to support this. Shown because at least one observation touches it."
    base = f"Rests on {', '.join(kinds)}." if kinds else f"Rests on {plural(n, 'minor observation')}."
    return base + {"strong": " Independent sources point the same way.", "moderate": " More than one kind of source fits, but other explanations remain open.", "weak": " Thin: one kind of source, or context explains most of it."}[s]


def confidence(c, L, top, level, span, sat):
    """How far to trust the assessment, from how much we could see. Nothing here changes the level."""
    n, good, bad = 0, [], []
    if c["imo"] and valid_imo(c["imo"]): n += 1; good.append("the IMO number identifies the hull")
    else: n -= 1; bad.append("there is no valid IMO number to tie records to the hull")
    if span >= 48: n += 1; good.append(f"{span / 24:.0f} days of track are stored")
    elif span < 6: n -= 1; bad.append("we hold almost no track")
    age = (c["now"] - c["ts"]) / 3600
    if age > 24: n -= 1; bad.append(f"it was last heard {age / 24:.0f} days ago")
    if sat.get("confirmed") or sat.get("absent"): n += 1; good.append("satellite images were checked")
    if level and len(L.kinds(top)) >= 3: n += 1; good.append("several independent kinds of source agree")
    elif level and len(L.kinds(top)) < 2 and "list" not in L.kinds(top): n -= 1; bad.append("it rests on one kind of source")
    if c["failed"]: n -= 1; bad.append(f"{plural(len(c['failed']), 'source')} did not answer")
    if c["listing"] and c["listing"]["match"] == "mmsi": n -= 1; bad.append("the list match is unconfirmed")
    word = "high" if n >= 3 else "medium" if n >= 1 else "low"
    s = "; ".join(x for x in ("In favour: " + ", ".join(good) if good else "", "Against: " + ", ".join(bad) if bad else "") if x)
    return word, s + "."


def blind(c, span, sat):
    g = []
    label = {"space": "Satellite checks", "voyage": "Port calls and cargo", "links": "Ownership and network", "news": "News", "weather": "Weather at the time of events", "track": "Track history"}
    for k, why in c["failed"].items(): g.append(f"{label.get(k, k)}: the source {why}")
    if not c["space"]: g.append("Satellite: no image has been checked for this ship in the last 14 days")
    elif not (sat.get("confirmed") or sat.get("absent")): g.append("Satellite: images exist but gave no clear answer")
    if not c["imo"] or not valid_imo(c["imo"]): g.append("Ownership: records are kept by IMO number and this ship broadcasts no valid one")
    if not c["tracked"]: g.append("Behaviour: the ship is outside the areas we analyse, so gaps, meetings and loitering are not monitored")
    elif span < 48: g.append(f"History: only {span:.0f} hours of track are stored, too little to know its habits")
    if not any(p.get("kind", "berth") == "berth" for p in c["voyage"].get("calls") or []) and "voyage" not in c["failed"]: g.append("Port calls: none recorded, so its last cargo and origin are unknown")
    ev = [a for a in c["alerts"] if a["type"] in ("dark", "cable", "loiter")][:6]
    if ev and len(c["weather"]) < len(ev) and "weather" not in c["failed"]: g.append(f"Weather: not available for {len(ev) - len(c['weather'])} of {plural(len(ev), 'event')}, so a storm cannot be ruled out as the cause")
    if any(a["type"] == "dark" and not a["ended"] for a in c["alerts"]): g.append("AIS gap: we have not seen where the ship was during the gap that is still open")
    g.append("Coverage: positions come from shore receivers. Silence far from land is normal and proves nothing")
    return g


def actions(c, st, top, level, real, sat, tainted):
    a = []
    if st["distress"] in ("strong", "moderate") or any(x["type"] == "distress" and c["now"] - x["ts"] < 86400 for x in c["alerts"]): a.append("Confirm with the responsible rescue coordination centre. They are the authority on distress signals")
    if (real.get("jump") or real.get("dark") or sat.get("absent")) and level: a.append("Run a satellite check on the next pass, to test whether the ship is where it reports")
    if real.get("sts") or real.get("draught"): a.append("Identify the other ship in the meeting and compare both draughts before and after")
    if real.get("dark"): a.append("Search the area around the gap for ships that slowed or went silent at the same time")
    if tainted: a.append("Read the source record for the listing and check that it is still in force and refers to this hull")
    if st["identity"] in ("moderate", "strong"): a.append("Confirm name, flag and IMO number against the IMO ship database (GISIS)")
    if st["cable"] in ("moderate", "strong"): a.append("Ask the cable operator whether a fault was logged at that time, and review the track for signs of a dragged anchor")
    if level >= 2: a.append("Put the ship on the watchlist, to be told when it moves or goes silent again")
    if level >= 2: a.append("Have a second analyst review the evidence before acting on it")
    if not c["imo"] and c["type"] in ("cargo", "tanker"): a.append("Find the IMO number from the name and call sign, then repeat the assessment")
    return a or ["No action needed. Assess again if a new alert appears"]


def summary(c, name, who, level, st, top, findings, benign, conf):
    where = f", last heard {c['port'][1]:.0f} NM from {c['port'][0]} at {iso(c['ts'])}" if c["port"] else ""
    size = f" of {c['length']} m" if c["length"] else ""
    s = [f"{name} is a {who[0].lower() + who[1:]}{size}{where}."]
    s[0] = re.sub(r"\ba (?=[aeiou])", "an ", s[0], count=1)
    main = [re.sub(r"^The ship is (?:sanctioned|listed as part of the shadow fleet) \((.+)\)$", r"The listing comes from: \1", f[1]) for f in findings if f[0] >= 1][:3]
    if main: s.append(". ".join(x[0].upper() + x[1:] for x in main) + ".")
    if level == 0: s.append("Nothing we hold suggests more than ordinary activity.")
    elif level == 1 and (c["listing"] or c["exposure"]) and not any(st[k] in ("moderate", "strong") for k in st if k not in ("ordinary", "jamming")): s.append("The records deserve attention, but its recent behaviour does not add to them." if not any(f[0] >= 1 and "AIS gap" in f[1] for f in findings) else "The records deserve attention. Its behaviour adds little on its own.")
    elif level >= 2: s.append(f"Taken together this is consistent with {TITLES[top].lower()}. It is not proof.")
    else: s.append("This is worth a look, but ordinary explanations remain likely.")
    if benign and level: s.append(f"{plural(len(benign), 'other observation')} {'was' if len(benign) == 1 else 'were'} set aside as ordinary or not verifiable.")
    return " ".join(s)


def timeline(ev, now):
    """Dated evidence, newest first. Context and the last fix are left out: they are not events."""
    out = [{"ts": e["ts"], "kind": e["kind"], "text": e["text"], "lat": e.get("lat"), "lon": e.get("lon"), "evidence": e["id"]} for e in ev.values() if e["ts"] and e["ts"] <= now + 3600 and e["kind"] not in ("context", "position")]
    return sorted(out, key=lambda t: -t["ts"])[:40]


def assess(mmsi: int) -> dict:
    """{mmsi, name, generated, headline, level: routine|notable|suspicious|critical, confidence: low|medium|high, confidence_why, summary,
    hypotheses: [{key, title, level: unsupported|weak|moderate|strong, support: [evidence ids], against: [ids], explanation, points_for, points_against}],
    findings: [{text, weight: low|medium|high, evidence: [ids]}], benign: [{text, evidence}], gaps: [str], actions: [str],
    evidence: [{id, kind, ts, text, source, url, basis}], timeline: [{ts, kind, text, lat, lon, evidence}]}"""
    return weigh(gather(mmsi))


# ------------------------------------------------------------------ the board
KEEP, POOL = 40, 150
RULES = zlib.crc32(Path(__file__).read_bytes())          # new rules make every stored assessment stale
_pass = threading.Lock()


def candidates(ctx: Around) -> list[tuple]:
    """[(points, mmsi, fingerprint)] for ships worth a full assessment. Uses the same residual weights, so common noise never gets in."""
    now, ev, seen = int(time.time()), {}, {}
    for a in db.read("SELECT id,ts,type,mmsi,mmsi2,lat,lon,title,details,disposition,updated,ended FROM alerts WHERE ts>? AND mmsi IS NOT NULL", (now - WINDOW,)):
        a["details"] = json.loads(a["details"] or "{}")
        w = 5 if a["type"] == "distress" and now - a["ts"] < 86400 and not a["disposition"] else residual(a, ctx)[0]
        for m in (a["mmsi"], a["mmsi2"]):
            if m: ev.setdefault(m, {}).setdefault(a["type"], []).append(w); seen[m] = max(seen.get(m, 0), a["updated"] or a["ts"])
    sat = {x["mmsi"]: x["i"] for x in db.read("SELECT mmsi,max(id) i FROM space_checks WHERE ts>? GROUP BY mmsi", (now - 14 * 86400,))}
    out = []
    for v in list(fleet.v.values()):
        if v.lat is None or v.ts < now - settings.live_hours * 3600: continue
        p = sum(stack(ws) for ws in ev.get(v.mmsi, {}).values())
        if v.listing:
            m = fleet.match(v); t = m["risk"].split(";") if m and m["match"] != "mmsi" else []
            p += 4 if "sanction" in t else 3 if "mare.shadow" in t else 0
        x = fleet.exposure.get(v.imo) if v.imo else None
        if x: p += x["points"] / 10
        if p < 1.5: continue
        if v.mmsi in fleet.watch: p += 2
        out.append((p, v.mmsi, f"{v.listing}|{x and x['points']}|{seen.get(v.mmsi, 0)}|{sat.get(v.mmsi, 0)}|{v.name}|{v.imo}|{RULES}|{now // 21600}"))
    return sorted(out, reverse=True)[:POOL]


def refresh_board(duty=.2, stop=lambda: False) -> int:
    """Re-assess only ships whose facts changed (or every 6 h), resting between them to stay at `duty` of one CPU. Returns the number assessed."""
    if not _pass.acquire(blocking=False): return 0
    try:
        ctx = around(0); cand = candidates(ctx); n = 0
        have = {r["mmsi"]: r["fp"] for r in db.read("SELECT mmsi,fp FROM board")}
        rows = []
        for p, m, fp in cand:
            if stop(): return n
            if have.get(m) == fp: continue
            t = time.thread_time()
            try: r = weigh(gather(m, deep=False, ctx=ctx))
            except Exception: log.exception("could not assess %s", m); continue
            n += 1
            keep = {k: r[k] for k in ("mmsi", "name", "headline", "level", "confidence", "top")} | {"reasons": [f["text"] for f in r["findings"][:3]], "generated": r["generated"]}
            rows.append((m, fp, LEVELS.index(r["level"]), r["score"], json.dumps(keep), r["generated"]))
            time.sleep(min(2, (time.thread_time() - t) * (1 / duty - 1)))
        if rows: db.write("INSERT OR REPLACE INTO board VALUES(?,?,?,?,?,?)", rows, many=True)       # one commit: the disk is slow
        if gone := [(m,) for m in have if m not in {c[1] for c in cand}]: db.write("DELETE FROM board WHERE mmsi=?", gone, many=True)
        day = time.strftime("%Y-%m-%d", time.gmtime())
        db.write("INSERT OR REPLACE INTO board_days VALUES(?,?,?,?)", [(day, r["mmsi"], r["level"], i + 1) for i, r in enumerate(_ranked())], many=True)
        db.write("DELETE FROM board_days WHERE day<?", (time.strftime("%Y-%m-%d", time.gmtime(time.time() - 14 * 86400)),))
        db.set("board_ts", int(time.time()))
        return n
    finally: _pass.release()


def _ranked(): return db.read("SELECT mmsi,level,score,data FROM board WHERE level>0 ORDER BY score DESC,mmsi LIMIT ?", (KEEP,))


def board() -> dict:
    """{"updated", "compared": date or None, "items": [{rank, mmsi, name, headline, level, confidence, reasons, why, change: new|up|down|same|None, change_text, type, flag, lat, lon, sog, ts}]} from the stored ranking."""
    days = [r["day"] for r in db.read("SELECT DISTINCT day FROM board_days WHERE day<? ORDER BY day DESC LIMIT 1", (time.strftime("%Y-%m-%d", time.gmtime()),))]
    was = {r["mmsi"]: r for r in db.read("SELECT mmsi,level,rank FROM board_days WHERE day=?", (days[0],))} if days else {}
    out = []
    for i, r in enumerate(_ranked()):
        d, v, p = json.loads(r["data"]), fleet.v.get(r["mmsi"]), was.get(r["mmsi"])
        change, text = (None, "No earlier ranking to compare with") if not days else ("new", "Not on the board before") if not p else \
            ("up", f"Was {LEVELS[p['level']]}") if p["level"] < r["level"] else ("down", f"Was {LEVELS[p['level']]}") if p["level"] > r["level"] else ("same", f"Same level, was number {p['rank']}")
        out.append({"rank": i + 1, **d, "why": f"Ranked {i + 1} as {d['level']}: " + "; ".join(x[0].lower() + x[1:] if x[1:2].islower() else x for x in d["reasons"][:2]) + f". Confidence {d['confidence']}.",
                    "change": change, "change_text": text, "type": v and TYPES[v.type], "flag": flag_of(r["mmsi"]), "lat": v and v.lat, "lon": v and v.lon, "sog": v and v.sog, "ts": v and v.ts})
    return {"updated": db.get("board_ts"), "compared": days[0] if days else None, "items": out}
