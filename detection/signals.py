"""News and official warnings as incidents: what happened, roughly where, and which ships are named.

Rules, not a model, so every label can be explained. A headline is a claim by its source: we keep the link, a short
extract, and how sure we are of the place and of the ship. Being named in a report says nothing about guilt.
"""

import asyncio
import hashlib
import logging
import re
import threading
import time

from config import settings
from database import db
from fleet import fleet, norm
from ingestion import news
from ontology import places
from ontology.geo import nm
from ontology.models import valid_imo

log = logging.getLogger("signals")
KEEP, KEEP_OFFICIAL = 90 * 86400, 730 * 86400          # accident reports appear a year after the event, so they stay longer
KINDS = {"attack": "Attack", "piracy": "Piracy or robbery", "seizure": "Seizure or detention", "collision": "Collision", "grounding": "Grounding", "cable": "Cable or pipeline damage", "fire": "Fire or explosion",
         "spill": "Spill", "casualty": "Loss or casualty", "closure": "Closure or blockage", "weather": "Severe weather", "navigation": "Navigation warning", "sanctions": "Sanctions", "other": "Other news"}
PRECISION = {"point": "Charted position", "port": "Port area", "passage": "Strait or channel", "coast": "Off this coast, exact place not stated", "sea": "Somewhere in this sea, exact place not stated"}

db.ensure("""
CREATE TABLE IF NOT EXISTS signals(id INTEGER PRIMARY KEY, grp INTEGER, ts INTEGER, source TEXT, official INTEGER, kind TEXT, event INTEGER, title TEXT, url TEXT UNIQUE, extract TEXT,
  note TEXT, lat REAL, lon REAL, radius INTEGER, place TEXT, precision TEXT);
CREATE INDEX IF NOT EXISTS signals_ts ON signals(ts);
CREATE INDEX IF NOT EXISTS signals_lat ON signals(lat) WHERE lat IS NOT NULL;
CREATE TABLE IF NOT EXISTS signal_ships(item INTEGER, norm TEXT, name TEXT, imo INTEGER, type INTEGER, PRIMARY KEY(item,norm)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS signal_ships_norm ON signal_ships(norm);
CREATE INDEX IF NOT EXISTS signal_ships_imo ON signal_ships(imo) WHERE imo>0;
""")

# ---------------------------------------------------------------- what happened
_I = lambda s: re.compile(s, re.I)
SHIP = r"(?:tankers?|ships?|vessels?|boats?|bulkers?|(?:bulk|LNG|gas|car|crude|ore) carriers?|boxships?|container ?ships?|warships?|ferr(?:y|ies)|trawlers?|tugs?|barges?|freighters?|VLCCs?|yachts?|dredgers?|frigates?|cruise liners?|supertankers?)"
MARITIME = _I(rf"\b(?:{SHIP}|shipping|seafarers?|crew(?:men|members?)?|maritime|port|harbou?r|strait|canal|sea|gulf|offshore|navy|naval|coast ?guard|anchorage|subsea|undersea|submarine|cargo|shipment|piracy|overboard|mariners|navigation|AIS|GNSS)\b")
_NO_HIT = r"(?!.{0,30}\b(?:record|highs?|lows?|target|million|billion|deals?|agreement|milestone|rates?)\b)"
RULES = [
    ("piracy", _I(r"\bpira(?:cy|tes?)\b|\bhijack|\barmed robber|\bboarded by (?:armed|pirates|robbers)|\b(?:intruders|gunmen|robbers|individuals|(?:armed|masked|unauthori[sz]ed) \w+)\b[^.]{0,20}\bboard(?:s|ed)?\b|\bkidnap")),
    ("attack", _I(rf"\battack(?:s|ed|ing)?\b(?! (?:boat|submarine|sub|helicopter|craft)\b)|\b(?:missile|drone|rocket|projectile|torpedo|air)s? ?(?:attack|strike|hit)|\bstruck by (?:an? )?(?:unknown |suspected )?(?:projectile|missile|drone|mine)|\bairstrikes?\b"
                  rf"|\b{SHIP} (?:(?:is|was|were|are|been) )?(?:hit|struck|targeted|damaged by (?:drone|missile|mine))\b{_NO_HIT}|\b(?:hit|hits|struck|strikes?|targets?|targeted|disables?|disabled|sinks?|fired on|opens? fire on)\b[^.]{{0,40}}\b{SHIP}\b{_NO_HIT}"
                  rf"|\b(?:strike|strikes) (?:on|in|at) |\blimpet mine|\bsea ?mines?\b|\bships? (?:hit|struck) ")),
    ("seizure", _I(r"\bseiz(?:e|es|ed|ing|ure|ures)\b|\bdetain(?:s|ed|ing)?\b|\bdetention\b|\bimpound|\binterdict(?:s|ed|ion|ions)\b|\bconfiscat|\barrest(?:s|ed)? (?:the |an? )?(?:ship|vessel|tanker)")),
    ("cable", _I(r"\b(?:subsea|undersea|submarine|power|data|internet|telecoms?|fib(?:re|er)|communications?) (?:cables?|pipelines?|cable systems?)\b[^.]{0,60}\b(?:cuts?|damag|sever|sabotag|fault|broke|broken|break|outage|repair|ruptur)"
                 r"|\b(?:cuts?|damag\w+|sever\w*|sabotag\w+|broken?|outage|ruptur\w+)\b[^.]{0,40}\b(?:subsea|undersea|submarine|telecoms?|internet|fib(?:re|er)|baltic|power) (?:\w+ )?(?:cables?|pipelines?)")),
    ("collision", _I(r"\bcollid(?:e|es|ed|ing)\b|\bcollisions?\b(?! (?:avoid|course|risk|regulation))|\ballisions?\b|\brammed\b")),
    ("grounding", _I(rf"\b(?:ran|runs?|running|went|hard) aground\b|\baground\b|\bgroundings?\b|\bgrounded\b[^.]{{0,20}}\b(?:off|near|on|{SHIP})\b|\b{SHIP} grounded\b|\brefloat")),
    ("fire", _I(rf"\bfires? (?:on ?board|on|aboard|breaks?|broke|erupt|in (?:the )?(?:engine|cargo|hold))\b|\b(?:engine ?room|container|cargo(?: hold)?|{SHIP}) (?:\w+ )?fires?\b|\b{SHIP} (?:burn|burns|burning|burned)\b|\bon fire\b|\bablaze\b|\bcatch(?:es)? fire|\bcaught fire|\bexplosions?\b|\bexplod(?:e|es|ed)\b")),
    ("casualty", _I(rf"\bsank\b|\bsinks?\b|\bsunk\b|\bsinking\b|\bcapsiz\w+|\bfounder(?:ed|ing)\b|\boverturned\b|\boverboard\b|\babandon(?:s|ed)? ship|\bloss of (?:\d+ |the )?(?:life|lives|containers|propulsion|{SHIP})|\bcontainers? lost\b|\bengine failure\b|\badrift\b"
                    rf"|\bderelict\b|\bseafarers?\b[^.]{{0,30}}\b(?:missing|killed|injured|dead|die[ds]?)\b|\b(?:crew|sailors?|fishermen)\b[^.]{{0,30}}\b(?:missing|killed|injured|dead|die[ds]?|rescued|evacuated)\b|\b(?:injury|injured|accident)\b[^.]{{0,60}}\b(?:on board|aboard|{SHIP})\b|\bhull puncture")),
    ("spill", _I(r"\b(?:oil|fuel|diesel|chemical|bunker) (?:spill|slick|leak)|\bspill(?:s|ed)? (?:of )?(?:oil|fuel|diesel)|\bleak(?:s|ed|ing)? (?:oil|fuel|diesel|gas)")),
    ("closure", _I(r"\b(?:ports?|canal|strait|terminals?|channel|harbou?r|waterway|berths?|bridge|locks?|shipping lanes?|navigation)\b[^.]{0,30}\b(?:clos(?:ed|es|ure|ures|ing)|shut(?:s|down)?|blocked|blockage|blockaded?|suspend(?:s|ed)|halt(?:s|ed)|paraly[sz]ed|reopen(?:s|ed|ing)?)\b"
                   r"|\b(?:clos(?:es|ed|ure of|ing)|shuts?|blocks?|suspends?|halts?|reopens?|blockade of|blockades)\b(?! (?:deal|sale|acquisition|merger))[^.]{0,20}\b(?:ports?|canal|strait|terminals?|harbou?r|waterway|channel)\b|\b(?:port|dock(?:er|work(?:er)?)?|pilots?|tug)s?\b[^.]{0,15}\b(?:strike|walkout)\b|\bnaval blockade\b")),
    ("weather", _I(r"\b(?:hurricane|typhoon|cyclone|tropical storm|winter storm|storm surge|gale(?:s|-force)?|tsunami|heavy weather|rogue wave)\b|\bstorm (?=[A-Z][a-z])")),
    ("navigation", _I(r"\b(?:GNSS|GPS|AIS)\b[^.]{0,40}\b(?:jam|spoof|interfer|disrupt|manipulat)|\b(?:jam|spoof)\w*\b[^.]{0,40}\b(?:GNSS|GPS|AIS|navigation|signals?)\b|\bnavigation(?:al)? warning")),
    ("sanctions", _I(r"\bsanction(?:s|ed|ing)?\b|\bblack ?list|\bOFAC\b|\b(?:shadow|dark|ghost) (?:fleet|tankers?|vessels?)\b|\bembargo(?:es|ed)?\b|\bprice cap\b")),
]
FIGURATIVE = _I(r"\b(?:cease-?fires?|under fire|fire ?(?:drill|fighting|sale)s?|cyber ?(?:-|\s)?attacks?|heart attack|perfect storm|spill-?overs?|(?:strikes?|struck|striking) (?:an? )?(?:\w+ )?(?:deals?|balance|agreement|partnership|gold)|in the pipeline|sinking fund|collision regulations|fire safety|attack ads?)\b")
# Words that mark comment, markets, courts and anniversaries: worth reading, but nothing to put on a map as happening now.
BACKGROUND = _I(r"\b(?:review|outlook|reinsurance|insurers?|premiums?|podcast|forum|survey|webinar|report to congress|stories|explain(?:ed|er)|what (?:we|you) need to know|how to|why|lessons?|strategy|accustomed|playbook|call(?:s|ed) (?:on|for)|risks?|analysis|for sale|auction"
                r"|plead(?:s|ed)?|fined|(?:loss|insurance) claims?|claims? (?:against|over)|lawsuit|court|sentenced|manslaughter|guilty|charged|jail(?:ed)?|bill|law|legislation|anniversary|season's|year in|in review|opinion|editorial|study|research|training|simulator|drills?|exercise|market|markets|prices?|rates?|hinges|forecast|could|may|might|warns?|warned"
                r"|fears?|threat(?:s|ens)?|preparedness|tender|contract|order(?:s|ed)?|deal|bids?|removal|completed|salvage[ds]?|released?|releases|commemorat|new rules?|technology|system for|solutions?|decade|history|museum|film|game|crackdown on|supply chain|mediate|dismantl|skirts?|payout|recycling|costs?|calls|insurance|stocks|futures|investigat(?:e|es|ion|or|ors) report|weekly|annual|monthly|dialogue|gathers?|enhance|surges?|spikes?|uptick|optimism|holds|record|cooperation|increased? in)\b|\?$")
HARD = {"attack", "piracy", "seizure", "collision", "grounding", "fire", "casualty", "spill", "cable"}


def classify(title: str, text: str = "") -> tuple[str, bool]:
    """(kind, whether it reports a specific event). The headline decides; the text only counts for clear accidents and attacks in its first sentences."""
    t, b = FIGURATIVE.sub(" ", title), FIGURATIVE.sub(" ", text[:400])
    t = re.sub(r"(?i)\bamid(?:st)?\b.*", "", t)          # "... amid attacks" is about something else
    if not MARITIME.search(t + " " + b): return "other", False
    kind = next((k for k, r in RULES if r.search(t)), None)
    if not kind:
        kind = next((k for k, r in RULES if k in HARD and (m := r.search(b)) and re.search(rf"\b{SHIP}\b", b[max(0, m.start() - 80):m.end() + 80], re.I)), None)
        if kind and BACKGROUND.search(title): kind = None
        return (kind, not BACKGROUND.search(b)) if kind else ("other", False)
    return kind, not BACKGROUND.search(title)


# ---------------------------------------------------------------- which ships
_NOUN = {2: r"(?:(?:oil|product|products|crude(?: oil)?|chemical|LNG|LPG|gas|fuel|shadow(?: fleet)?|derelict|supply) )?tanker|(?:LNG|LPG|gas) carrier|VLCC|VLGC|supertanker|M/?T",
         1: r"bulk carrier|bulker|container ?ship|boxship|(?:general |refrigerated |ro-ro |dry )?cargo (?:ship|vessel)|freighter|car carrier|ore carrier|feeder|reefer|livestock carrier|roll-on/roll-off cargo vessel",
         3: r"cruise ship|cruise liner|(?:\w+ )?ferry|passenger (?:ship|vessel)|ro-pax", 4: r"(?:\w+ )?trawler|fishing (?:vessel|boat)|longliner|scallop dredger", 5: r"tug(?:boat)?",
         0: r"M/?V|motor vessel|vessel|ship|FSO|FPSO|FSRU|yacht|barge|dredger|research vessel|survey vessel|supply vessel|guard vessel"}
_LEAD = re.compile(r"(?<![\w-])(?:" + "|".join(f"(?P<t{k}>{v})" for k, v in _NOUN.items()) + r")(?:,? (?:named|called|known as|the))?,?\s+(?P<q>[\"'“‘]?)", re.I)
_TOKEN = re.compile(r"\s*((?:[A-Z][\w'’./&-]*|\d{1,4}|[IVX]+)(?=[\s,.;:()\"”’'\[]|$)|(?:of the|of|de|del|da) (?=[A-Z]))")
_IMO = re.compile(r"\bIMO(?: ?(?:No\.?|number|:|#))*\s?(\d{7})\b", re.I)
_PREFIX = {"MSC", "MAERSK", "EVER", "COSCO", "CMA", "NYK", "HMM", "OOCL", "HYUNDAI", "APL", "ZIM", "WAN", "STENA", "BBC", "AAL", "GASLOG", "NAVIOS", "SEAWAYS", "MOL", "BERGE", "FRONT", "NISSOS", "MINERVA", "HOEGH", "TORM", "SCF", "NS"}
# Capitalised words that follow "tanker" or "ship" without being its name.
_NOT = {norm(x) for x in """the a an and or in on at off of to for from by with after as is was were are has had have will its his her their this that these those it he she they we us uk eu un usa
 iran russia china israel india japan ukraine cuba venezuela turkey greece monday tuesday wednesday thursday friday saturday sunday january february march april may june july august september october november december
 houthi houthis iranian russian chinese israeli ukrainian american british greek turkish indian korean filipino reuters bloomberg ukmto ambrey irgc centcom navy coast guard government ministry president
 owner owners operator operators company companies group captain master crew officials authorities new old two three four five six seven eight nine ten more another shipping maritime marine news port sea gulf strait
 attack attacks attacked fire fires collision collide collides sinks sank sinking seized seizure hit hits struck strike boom rates market markets traffic crash explosion orders order values fleet fleets sale sales losses
 recycling class size aid aids safety security design register registry finance""".split()}
_COMMERCE = _I(r"\b(?:orders?|newbuild(?:s|ing|ings)?|fuel(?:s|ed)?|holds|sold|acquires?|delivers?|names)\b")


def _titlecase(s):
    w = [x for x in re.findall(r"[A-Za-z][\w'’-]*", s) if len(x) > 3]
    return len(w) > 3 and sum(x[0].isupper() for x in w) > .6 * len(w)


def _run(s, i):
    """Consecutive name-like words from position i: [(word, end)]."""
    out = []
    while len(out) < 6 and (m := _TOKEN.match(s, i)):
        w = m[1].strip()
        out.append((w.rstrip(".,"), m.end()))
        i = m.end()
        if s[i:i + 1] in ",;:()" or w.endswith(".") and len(w) > 3: break
    while out and out[-1][0] in ("of the", "of", "de", "del", "da"): out.pop()
    return out


def _is_place(n): return places.fold(n) in places.gazetteer()


def ships(title: str, text: str, known=frozenset()) -> list[dict]:
    """Ships named in the words given: [{name, norm, imo, type}].

    A name counts when it follows a ship word ("tanker Symi"), stands in quotes after one, or begins with an operator's prefix
    and is a ship we know ("Maersk Yosemite"). A headline where every word is capitalised proves nothing, so there the name must be known too."""
    found = {}
    imos = [int(x) for x in _IMO.findall(title + " " + text) if valid_imo(int(x))]
    for s, caps in ((title, _titlecase(title)), (text, False)):
        for m in _LEAD.finditer(s):
            if not caps and re.match(r"[A-Z][a-z]", m[0]) and s[max(0, m.start() - 2):m.start()].strip("\"'“ ") not in ("", "."): continue        # part of a company or product name
            run = _run(s, m.end())
            if m["q"] and (q := re.match(r"([A-Z0-9][\w .&/-]{1,30})[\"'”’]", s[m.end():])): run, quoted = [(q[1], 0)], True
            else: quoted = False
            if not run: continue
            words = [w for w, _ in run]
            hit = next((n for n in range(len(words), 0, -1) if norm(" ".join(words[:n])) in known), 0)
            if caps and not quoted:
                if hit < 2: continue             # a single capitalised word in a headline is as likely a verb
                words = words[:hit]
            elif 1 < hit < len(words): words = words[:hit]
            while words and norm(words[-1]) in _NOT and len(words) > 1: words.pop()
            name = " ".join(words)
            if not words or norm(words[0]) in _NOT or len(norm(name)) < 3 or norm(name).isdigit() or not quoted and _is_place(name): continue
            _add(found, name, int(m.lastgroup[1]) if m.lastgroup and m.lastgroup[0] == "t" else next(k for k in _NOUN if m[f"t{k}"]))
        for m in re.finditer(r"\b[A-Z][A-Za-z]+\b", s):
            if m[0].upper() not in _PREFIX: continue
            words = [w for w, _ in _run(s, m.start())]
            n = next((n for n in range(len(words), 1, -1) if norm(" ".join(words[:n])) in known), 0)
            if n and not any(norm(" ".join(words[:n])) in f for f in found): _add(found, " ".join(words[:n]), 0)
    out = list(found.values())
    if len(out) == 1 and len(set(imos)) == 1: out[0]["imo"] = imos[0]
    else: out += [{"name": f"IMO {i}", "norm": f"IMO{i}", "imo": i, "type": 0} for i in dict.fromkeys(imos)]
    return out[:12]


def _add(found, name, kind):
    k = norm(name)
    if k not in found or not found[k]["type"]: found[k] = {"name": name[:60], "norm": k, "imo": 0, "type": kind}


def known_names():
    """Every ship name we have heard or have on a sanctions list. Built for one pass and dropped: it is several megabytes."""
    n = {norm(v.name) for v in list(fleet.v.values()) if v.name}
    return n | {norm(r["name"]) for r in list(fleet.listings.values())}


# ---------------------------------------------------------------- one item
_DATELINE = re.compile(r"^(?:By [^()]{3,80}?)?(?:[A-Z][A-Z .,]{3,40}, )?(?:(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.? \d{1,2}(?:, \d{4})?)? ?\((?:Reuters|Bloomberg|AP|AFP)\) ?[–—-]+ ?|^By Bloomberg News ")


def analyse(r: dict, known=frozenset()) -> dict | None:
    """Row for storage, or None for a general-news item that is not a clear incident at sea."""
    text = _DATELINE.sub("", r.get("text") or "")
    if r.get("kind_hint"): kind, event = r["kind_hint"], True
    else: kind, event = classify(r["title"], text)
    if r.get("note"): event = False
    out = {"kind": kind, "lat": None, "lon": None, "radius": None, "place": None, "precision": None}
    if r.get("lat") is not None:
        out |= {"lat": r["lat"], "lon": r["lon"], "radius": 3, "place": r.get("place"), "precision": "point"}
    elif kind != "other" and r.get("kind_hint") is None and (p := places.locate(r["title"], text)):
        out |= {"lat": p.lat, "lon": p.lon, "radius": p.radius, "place": p.name, "precision": p.precision}
    if kind not in HARD | {"navigation"} and not out["place"]: event = False
    named = ships(r["title"], text, known) if not (r.get("kind_hint") == "navigation") else []
    if r.get("loose") and (kind not in HARD or not event or not (named or out["place"]) or not re.search(rf"\b{SHIP}\b", r["title"], re.I)): return None
    cut = text[:200].rsplit(" ", 1)[0].rstrip(" .,;:") + "…" if len(text) > 200 else text
    return out | {"event": int(event), "ts": min(r["ts"], int(time.time())), "source": r["source"], "official": r.get("official", 0), "title": r["title"], "url": r["url"], "extract": cut[:200], "note": r.get("note"), "ships": named}


# ---------------------------------------------------------------- the same event in several papers
_NUM = {w: n for n, w in enumerate("one two three four five six seven eight nine ten".split(), 1)}
_STOP = set("a an the of in on at to for from by with after as is was were are off near and or its more ship ships vessel vessels tanker tankers says say new over into amid report reports update".split())


_SAME = {"struck": "strik", "strikes": "strik", "hits": "strik", "hit": "strik"}


def _words(s): return {_SAME.get(w) or re.sub(r"(?:ing|ed|es|s|e)$", "", w) for w in re.findall(r"[a-z0-9]{3,}", places.fold(s)) if w not in _STOP}


def same_event(a: dict, b: dict) -> bool:
    """Cautious on purpose: two entries for one event are a nuisance, two events shown as one is an error."""
    if a["source"] == b["source"] or a["kind"] == "other" or b["kind"] == "other" or abs(a["ts"] - b["ts"]) > 4 * 86400: return False
    wa, wb = _words(a["title"]), _words(b["title"])
    alike = len(wa & wb) / max(1, min(len(wa), len(wb)))
    if alike >= .75 and len(wa & wb) >= 4: return True
    if a["kind"] != b["kind"]: return False
    if {s["norm"] for s in a["ships"]} & {s["norm"] for s in b["ships"]}: return True
    na, nb = wa & _NUM.keys(), wb & _NUM.keys()
    if na and nb and not na & nb: return False            # two ships hit, four ships hit
    if a["place"] is None or a["place"] != b["place"] or abs(a["ts"] - b["ts"]) > 2 * 86400: return False
    if a["kind"] in ("collision", "grounding", "fire", "spill"): return alike >= .25          # rare enough that one place in two days is one event
    if a["precision"] == "port" and na & nb and alike >= .3 and abs(a["ts"] - b["ts"]) < 86400: return True
    return a["precision"] in ("port", "passage", "coast") and alike >= .5 and len(wa & wb) >= 2


COLS = ("ts", "source", "official", "kind", "event", "title", "url", "extract", "note", "lat", "lon", "radius", "place", "precision")


def store(rows: list[dict]) -> int:
    """Adds items not seen before and groups them with earlier reports. Blocking."""
    cut, new = time.time() - KEEP, []
    rows = [r for r in {r["url"]: r for r in rows}.values() if r["ts"] > (time.time() - KEEP_OFFICIAL if r.get("official") else cut)]
    seen = set()
    for i in range(0, len(rows), 400):
        part = [r["url"] for r in rows[i:i + 400]]
        seen |= {x["url"] for x in db.read(f"SELECT url FROM signals WHERE url IN ({','.join('?' * len(part))})", part)}
    rows = sorted((r for r in rows if r["url"] not in seen), key=lambda r: r["ts"])
    if not rows: return 0
    known = known_names()
    new = [a for r in rows if (a := analyse(r, known))]
    if not new: return 0
    recent = _with_ships(db.read("SELECT id,grp,ts,source,kind,title,place,precision FROM signals WHERE ts>? AND kind!='other'", (min(a["ts"] for a in new) - 5 * 86400,)))
    for a in new:
        twin = next((b for b in recent if same_event(a, b)), None)
        i = db.write(f"INSERT OR IGNORE INTO signals(grp,{','.join(COLS)}) VALUES(?,{','.join('?' * len(COLS))})", (twin["grp"] if twin else None, *[a[c] for c in COLS]))
        if not twin: db.write("UPDATE signals SET grp=id WHERE id=?", (i,))
        if a["ships"]: db.write("INSERT OR IGNORE INTO signal_ships VALUES(?,?,?,?,?)", [(i, s["norm"], s["name"], s["imo"], s["type"]) for s in a["ships"]], many=True)
        recent.append(a | {"id": i, "grp": twin["grp"] if twin else i})
    return len(new)


def _with_ships(rows):
    by = {}
    for i in range(0, len(rows), 400):
        part = [r["id"] for r in rows[i:i + 400]]
        for s in db.read(f"SELECT * FROM signal_ships WHERE item IN ({','.join('?' * len(part))})", part): by.setdefault(s["item"], []).append(s)
    for r in rows: r["ships"] = by.get(r["id"], [])
    return rows


# ---------------------------------------------------------------- polling
_state: dict = {}
_lock = threading.Lock()


def _due(now):
    global _state
    if not _state: _state = db.get("signals_sources", {})
    return [s for s in news.SOURCES if now >= _state.get(s, {}).get("next", 0)]


def poll(source: str) -> int:
    """One source, once. Failures push the next try further out, up to 12 hours. Blocking."""
    with _lock:
        st, now = _state.setdefault(source, {}), int(time.time())
        every = news.EVERY.get(source, 2400)
        try:
            rows = news.fetch(source, st)
            n = store(rows) if rows else 0
            if rows and source in news.IN_FORCE: _withdraw(source, {r["url"] for r in rows})
            st.update(ok=now, error="", fails=0, next=now + every)
        except Exception as e:
            fails = st.get("fails", 0) + 1
            st.update(error=str(e)[:120] if isinstance(e, RuntimeError) else "sent something we could not use", fails=fails, next=now + min(43200, every * 2 ** min(fails - 1, 5)))
            log.info("%s %s", source, st["error"])
            if not isinstance(e, RuntimeError): log.exception("news source failed")
            n = 0
        db.set("signals_sources", _state)
        return n


def _withdraw(source, current):
    """Official warnings are published as the full set in force: what is no longer there has been cancelled."""
    gone = [(r["id"],) for r in db.read("SELECT id,url FROM signals WHERE source=?", (source,)) if r["url"] not in current]
    if gone: db.write("DELETE FROM signals WHERE id=?", gone, many=True)


async def run():
    """One source at a time, a few seconds apart, so nobody is asked twice in a row and memory stays flat."""
    await asyncio.sleep(45)
    while True:
        for s in await asyncio.to_thread(_due, time.time()):
            if n := await asyncio.to_thread(poll, s): log.info("%s: %d new", s, n)
            await asyncio.sleep(6)
        await asyncio.to_thread(purge)
        await asyncio.sleep(300)


def purge():
    now = int(time.time())
    old = [(r["id"],) for r in db.read("SELECT id FROM signals WHERE ts<? AND (official=0 OR ts<?)", (now - KEEP, now - KEEP_OFFICIAL))]
    if old:
        db.write("DELETE FROM signal_ships WHERE item=?", old, many=True)
        db.write("DELETE FROM signals WHERE id=?", old, many=True)


def sources() -> list[dict]:
    st = _state or db.get("signals_sources", {})
    return [{"name": s, "ok": st.get(s, {}).get("ok", 0), "error": st.get(s, {}).get("error", "")} for s in news.SOURCES]


# ---------------------------------------------------------------- queries
_SEL = "SELECT id,grp,ts,source,official,kind,event,title,url,extract,note,lat,lon,radius,place,precision FROM signals"


def _shape(rows):
    """One entry per event: the first report leads, later ones are listed under `also`."""
    ids = list({r["grp"] for r in rows})
    allrows = []
    for i in range(0, len(ids), 400): allrows += db.read(f"{_SEL} WHERE grp IN ({','.join('?' * len(ids[i:i + 400]))}) ORDER BY ts,id", ids[i:i + 400])
    groups = {}
    for r in _with_ships(allrows): groups.setdefault(r["grp"], []).append(r)
    out = []
    for g in groups.values():
        lead = next((r for r in g if r["precision"] in ("point", "port", "passage")), g[0])
        d = {k: v for k, v in lead.items() if v is not None and k not in ("grp", "ships")}
        d["ts"] = g[0]["ts"]
        d["ships"] = [{"name": s["name"]} | ({"imo": s["imo"]} if s["imo"] else {}) for s in {s["norm"]: s for r in g for s in r["ships"]}.values()]
        if len(g) > 1: d["also"] = [{"title": r["title"], "url": r["url"], "source": r["source"], "ts": r["ts"]} for r in g if r is not lead]
        if d.get("lat") is not None: d["region"] = places.region(d["lat"], d["lon"])
        out.append(d)
    return sorted(out, key=lambda d: -d["ts"])


_LIVE = "(kind='navigation' AND official=1)"          # still in force however old, or it would have been withdrawn


def feed(hours: int = 168, limit: int = 300, only: str = "") -> list[dict]:
    """News, newest first. only: a kind, "incidents" (specific events, not comment) or "map" (specific events with a place, without extracts).
    Official warnings in force are a separate list: there are hundreds, mostly about lights and buoys."""
    w, a = {"": ("", ()), "incidents": ("AND event=1", ()), "map": ("AND event=1 AND lat IS NOT NULL", ())}.get(only, ("AND kind=?", (only,)))
    out = _shape(db.read(f"{_SEL} WHERE ts>? AND NOT {_LIVE} {w} ORDER BY ts DESC LIMIT ?", (int(time.time()) - hours * 3600, *a, limit)))
    return [{k: v for k, v in r.items() if k not in ("extract", "note", "ships")} for r in out] if only == "map" else out


def warnings(limit: int = 400) -> list[dict]:
    return _shape(db.read(f"{_SEL} WHERE {_LIVE} ORDER BY ts DESC LIMIT ?", (limit,)))


def near(lat: float, lon: float, radius_nm: float = 150, days: int = 14) -> list[dict]:
    """[{id, ts, title, url, source, kind, lat, lon, place, distance_nm}] newest first.

    Only specific events placed to a port, a strait or a charted point. Reports that name just a sea or a coast are in regional()."""
    return _around(lat, lon, radius_nm, days, lambda r, d: r["precision"] in ("point", "port", "passage") and d <= radius_nm)


def regional(lat: float, lon: float, days: int = 14) -> list[dict]:
    """Events reported somewhere along the coast or in the sea this position lies in. The distance is to a nominal centre, so it is not given."""
    return [{k: v for k, v in r.items() if k != "distance_nm"} for r in _around(lat, lon, 700, days, lambda r, d: r["precision"] in ("coast", "sea") and d <= r["radius"] <= 700)]


def _around(lat, lon, span, days, keep):
    rows = db.read(f"{_SEL} WHERE lat BETWEEN ? AND ? AND (ts>? OR {_LIVE}) AND event=1 AND kind!='other'", (lat - span / 60, lat + span / 60, int(time.time()) - days * 86400))
    dist = {r["id"]: nm(lat, lon, r["lat"], r["lon"]) for r in rows}
    hits = [r for r in rows if keep(r, dist[r["id"]])]
    return [r | {"distance_nm": round(dist.get(r["id"], nm(lat, lon, r["lat"], r["lon"])))} for r in _shape(hits)] if hits else []


def about(name: str, imo: int | None = None) -> list[dict]:
    """News items naming a ship, same shape as near(), with match: imo (firm) or name (unconfirmed), and same_name, how many ships we know by that name."""
    v = fleet.v.get(fleet.by_imo.get(imo or 0, 0))
    return named(name, imo, v.type if v else 0)


def named(name, imo=None, kind=0, at=None):
    k = norm(name)
    rows = db.read("SELECT s.item,s.imo,s.type FROM signal_ships s WHERE s.norm=? OR (s.imo>0 AND s.imo=?)", (k if len(k) >= 3 else "", imo or -1))
    firm = {r["item"] for r in rows if imo and r["imo"] == imo}
    # A different IMO number, or a tanker where the report says ferry, is a different ship.
    loose = {r["item"] for r in rows if r["item"] not in firm and not (r["imo"] and imo) and not (r["type"] and kind not in (0, 9, 10, r["type"]) and {r["type"], kind} != {3, 8})}
    twins = _same_name(k) if loose else 0
    if twins > 3: loose = set()          # a common name: guessing would be wrong more often than right
    ids = sorted(firm | loose)
    if not ids: return []
    grps = {r["id"]: r["grp"] for r in db.read(f"SELECT id,grp FROM signals WHERE id IN ({','.join('?' * len(ids))})", ids)}
    sure = {grps[i] for i in firm if i in grps}
    out = _shape([{"grp": g} for g in set(grps.values())])
    by = {r["id"]: r["grp"] for r in db.read(f"SELECT id,grp FROM signals WHERE grp IN ({','.join('?' * len(set(grps.values())))})", list(set(grps.values())))} if grps else {}
    for r in out:
        r["match"] = "imo" if by.get(r["id"]) in sure else "name"
        if r["match"] == "name": r["same_name"] = max(1, twins)
        if at and r.get("lat") is not None: r["distance_nm"] = round(nm(*at, r["lat"], r["lon"]))
    return out


def _same_name(k):
    """Distinct ships known by this name, on air or on a list."""
    return len({v.imo or -v.mmsi for v in list(fleet.v.values()) if norm(v.name) == k} | {r["imo"] or r["id"] for r in list(fleet.listings.values()) if norm(r["name"]) == k})

