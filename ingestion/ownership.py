"""Who owns and runs ships: OpenSanctions entity files (bulk, daily) and Wikidata (one ship at a time).

The combined "maritime" entity file has not been rebuilt since April 2025, so the current files of the lists it is made of
are read instead. They share entity ids, which lets a company named by one list be recognised on another.
"""

import json
import re
import threading
import time
from urllib.parse import quote, unquote

import httpx

from ingestion import fetch

URL = "https://data.opensanctions.org/datasets/latest/{}/entities.ftm.json"
AGENT = {"User-Agent": "maritime-awareness/2.0"}
LINKED = ("ua_war_sanctions", "us_ofac_sdn", "gb_fcdo_sanctions", "kp_rusi_reports", "tokyo_mou_detention", "black_sea_mou_detention", "paris_mou_banned", "un_1718_vessels")
STATUS = ("eu_journal_sanctions", "ca_dfatd_sema_sanctions")      # no ship links of their own, but they say who is sanctioned
_SCHEMA = re.compile(rb'"schema": ?"(\w+)"')
_ENDS = {"Ownership": ("owner", "asset"), "UnknownLink": ("subject", "object"), "Directorship": ("director", "organization"), "Representation": ("agent", "client")}
_PARTY = {"Vessel", "Company", "Organization", "LegalEntity", "Person"}
_WANT = {x.encode() for x in (*_PARTY, *_ENDS, "Sanction")}


def lines(dataset: str):
    """Yields the publisher's date for the file, then each line, never holding more than one chunk."""
    with httpx.stream("GET", URL.format(dataset), headers=AGENT | {"Accept-Encoding": "gzip"}, timeout=httpx.Timeout(60, connect=20), follow_redirects=True) as r:
        r.raise_for_status()
        yield r.headers.get("last-modified", "").encode()
        rest = b""
        for chunk in fetch.pieces(r, 400 << 20, 3 * 3600):
            if len(rest) > 8e6: raise ValueError(f"{dataset}: unexpectedly large")
            *full, rest = (rest + chunk).split(b"\n")
            yield from full
        if rest: yield rest


def _num(xs, digits):
    for x in xs or ():
        x = "".join(c for c in x if c in "0123456789")
        if len(x) == digits: return int(x)
    return 0


def _web(xs): return next((x for x in xs or () if x.startswith(("https://", "http://"))), "")


def parse(line: bytes, dataset: str):
    """("node"|"edge"|"list", row) tuples for one entity. Personal details other than name and nationality are never read."""
    m = _SCHEMA.search(line)
    if not m or m[1] not in _WANT: return
    e = json.loads(line)
    s, p, one = e["schema"], e["properties"], lambda k: (p.get(k) or [""])[0]
    if s in _ENDS:
        a, b = (p.get(k) or () for k in _ENDS[s])
        for x in a:
            for y in b: yield "edge", (dataset, s, x, y, one("role"), min(p.get("startDate") or [""]), max(p.get("endDate") or [""]), max(p.get("date") or [""]))
    elif s == "Sanction":
        for x in p.get("entity") or ():
            yield "list", (x, dataset, one("authority"), one("program"), "; ".join(p.get("reason") or p.get("summary") or ())[:3000],
                           min(p.get("startDate") or p.get("listingDate") or [""]), max(p.get("endDate") or [""]), _web(p.get("sourceUrl")))
    else:
        person, ship = s == "Person", s == "Vessel"
        land = p.get("nationality") or p.get("citizenship") or p.get("country") if person else p.get("flag") if ship else p.get("country") or p.get("jurisdiction")
        alt = list(dict.fromkeys(p.get("name", []) + p.get("alias", []) + p.get("previousName", [])))
        extra = {"type": one("type"), "built": one("buildDate")[:4], "gross": one("grossRegisteredTonnage"), "past_flags": p.get("pastFlags", [])[:8]} if ship else {}
        note = "" if person else (p.get("description") or p.get("notes") or [""])[0]
        yield "node", (e["id"], dataset, s, e.get("caption") or (alt or ["Unnamed"])[0], ((land or [""])[0])[:2].upper(), ";".join(p.get("topics", [])), _web(p.get("sourceUrl")),
                       _num(p.get("imoNumber"), 7), _num(p.get("mmsi"), 9) if ship else 0, "|".join(alt)[:600], note[:2000], json.dumps({k: v for k, v in extra.items() if v}))


# ------------------------------------------------------------------ Wikidata
WIKI = "https://query.wikidata.org/sparql"
_PROPS = {"P127": "owner", "P137": "operator", "P176": "builder", "P1093": "gross", "P18": "image"}
_lock, _next = threading.Lock(), {"t": 0.0}


class Busy(Exception):
    """Wikidata is refusing or rate-limiting us, or too many of our own lookups are waiting."""


def parse_wiki(j: dict) -> dict:
    """{item, owner: [{id, name, start, end}], operator, builder, gross, image, image_page}; {} when Wikidata has no such ship."""
    out = {}
    for b in j["results"]["bindings"]:
        g = lambda k: b.get(k, {}).get("value", "")
        k, v, label = _PROPS.get(g("p").rsplit("/", 1)[-1]), g("v"), g("vLabel")
        item = g("s").rsplit("/", 1)[-1]
        if out.setdefault("item", item) != item: continue          # two items claim this IMO: keep to one
        if not k or g("rank").endswith("DeprecatedRank"): continue
        if k == "gross":
            if re.fullmatch(r"\+?\d+(\.\d+)?", v): out.setdefault(k, round(float(v)))
        elif k == "image":
            f = unquote(v.rsplit("/", 1)[-1]).replace("_", " ")
            out.setdefault("image", f"https://commons.wikimedia.org/wiki/Special:FilePath/{quote(f)}?width=640")
            out.setdefault("image_page", f"https://commons.wikimedia.org/wiki/File:{quote(f.replace(' ', '_'))}")
        elif label and not re.fullmatch(r"Q\d+", label):
            r = {"id": v.rsplit("/", 1)[-1], "name": label[:120], "start": g("start")[:10], "end": g("end")[:10]}
            if r not in out.setdefault(k, []): out[k].append(r)
    return out


def wikidata(imo: int, contact: str) -> dict:
    """Blocking, at most one request every 1.5 seconds. Raises on failure, so that only real answers are cached.

    Wikimedia's User-Agent policy requires a way to reach the operator and refuses (403) clients that give none."""
    if not _lock.acquire(timeout=8): raise Busy("Wikidata lookups are queueing")
    try:
        wait = _next["t"] - time.monotonic()
        if wait > 5: raise Busy("Wikidata asked us to slow down")
        time.sleep(max(0, wait))
        _next["t"] = time.monotonic() + 1.5
        q = (f'SELECT ?s ?p ?v ?vLabel ?start ?end ?rank WHERE {{ ?s wdt:P458 "{int(imo)}". OPTIONAL {{ VALUES (?p ?ps) {{ {" ".join(f"(p:{k} ps:{k})" for k in _PROPS)} }} '
             '?s ?p ?st. ?st ?ps ?v; wikibase:rank ?rank. OPTIONAL { ?st pq:P580 ?start } OPTIONAL { ?st pq:P582 ?end } } SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul". } } ORDER BY ?s LIMIT 100')
        r = fetch.get(WIKI, limit=1 << 20, seconds=20, params={"query": q}, headers={"User-Agent": f"maritime-awareness/2.0 ({contact})", "Accept": "application/sparql-results+json"}, timeout=12)
        if r.status_code in (403, 429, 503):
            after = r.headers.get("retry-after", "")
            _next["t"] = time.monotonic() + (min(3600, int(after)) if after.isdecimal() else 600)
            raise Busy("Wikidata refused the request for now")
        r.raise_for_status()
        return parse_wiki(r.json())
    finally: _lock.release()
