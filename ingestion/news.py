"""Maritime news and official warnings: trade-press feeds, UK MAIB, Danish Maritime Authority, US NGA, GDELT. All keyless.

Fetches and parses only. Every source returns [{ts, title, url, text, source, official, lat, lon, kind_hint, note}]; the caller
keeps a headline, a link and a short extract, never the article. Blocking: call from a thread.
"""

import calendar
import html
import json
import re
import time
import zlib
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from xml.parsers import expat

import httpx

UA = {"User-Agent": "maritime-awareness/2.0", "Accept-Encoding": "gzip"}
MAX = 4 << 20            # decoded bytes; the largest real answer is about 0.5 MB
FEEDS = {"gCaptain": "https://gcaptain.com/feed/", "Splash247": "https://splash247.com/feed/", "The Maritime Executive": "https://maritime-executive.com/articles.rss",
         "Hellenic Shipping News": "https://www.hellenicshippingnews.com/feed/", "Seatrade Maritime": "https://www.seatrade-maritime.com/rss.xml",
         "MarineLink": "https://www.marinelink.com/news/rss?take=30", "UK MAIB": "https://www.gov.uk/maib-reports.atom"}
OTHERS = {"Danish Maritime Authority": "https://niord.dma.dk/rest/public/v1/messages?lang=en",
          "NGA broadcast warnings": "https://msi.nga.mil/api/publications/broadcast-warn?output=json&status=active",
          "NGA piracy reports": "https://msi.nga.mil/api/publications/asam?output=json&sort=date",
          "GDELT": "https://api.gdeltproject.org/api/v2/doc/doc?" + urlencode({"query": '(tanker OR "cargo ship" OR "container ship" OR "bulk carrier") (attacked OR seized OR collision OR aground OR hijacked OR fire) sourcelang:eng',
                                                                             "mode": "artlist", "format": "json", "maxrecords": 50, "timespan": "24h", "sort": "datedesc"})}
SOURCES = FEEDS | OTHERS
IN_FORCE = {"Danish Maritime Authority", "NGA broadcast warnings"}      # each answer is the whole set of warnings now in force
# Seconds between polls. GDELT asks for at most one request in 5 seconds and refuses often, so it is asked rarely.
EVERY = {"GDELT": 2 * 3600, "UK MAIB": 6 * 3600, "Danish Maritime Authority": 3600, "NGA broadcast warnings": 3600, "NGA piracy reports": 6 * 3600}


def get(url: str, state: dict) -> bytes | None:
    """Body, or None when unchanged. `state` carries the ETag and Last-Modified between calls. Size-limited before and after unpacking."""
    h = dict(UA)
    if state.get("etag"): h["If-None-Match"] = state["etag"]
    if state.get("modified"): h["If-Modified-Since"] = state["modified"]
    with httpx.stream("GET", url, headers=h, timeout=30, follow_redirects=False) as r:
        if r.status_code == 304: return None
        if r.status_code != 200: raise RuntimeError({403: "refused our request", 429: "asked us to slow down", 503: "is unavailable"}.get(r.status_code, f"answered {r.status_code}"))
        raw, enc, end = bytearray(), r.headers.get("content-encoding", "identity"), time.time() + 60
        for c in r.iter_raw():
            raw += c
            if len(raw) > MAX or time.time() > end: raise RuntimeError("sent too much data")
        tags = {"etag": r.headers.get("etag", "")[:200], "modified": r.headers.get("last-modified", "")[:80]}
    if enc == "gzip":
        d = zlib.decompressobj(31)
        raw = d.decompress(bytes(raw), MAX)
        if d.unconsumed_tail: raise RuntimeError("sent too much data")
    elif enc != "identity": raise RuntimeError(f"used an unknown encoding ({enc[:20]})")
    state.update(tags)
    return bytes(raw)


def clean(s: str) -> str:
    """Plain text on one line from feed HTML."""
    s = re.sub(r"(?is)<(script|style|figure)\b.*?</\1>", " ", html.unescape(s or ""))
    return " ".join(html.unescape(re.sub(r"<[^>]*>", " ", s)).replace("\ufeff", "").split())


def link(u: str) -> str:
    """The address without tracking tags, or '' when it is not a plain web link."""
    try: p = urlsplit((u or "").strip())
    except ValueError: return ""
    if p.scheme not in ("http", "https") or not p.hostname or p.username or len(u) > 600 or re.search(r"[\s<>\"']", u.strip()): return ""
    return urlunsplit(p._replace(query=urlencode([(k, v) for k, v in parse_qsl(p.query) if not k.startswith("utm_")]), fragment=""))


def when(s: str) -> int:
    s = (s or "").strip()
    try: return int(calendar.timegm(time.strptime(s[:19], "%Y-%m-%dT%H:%M:%S"))) - _offset(s[19:]) if re.match(r"\d{4}-\d\d-\d\dT", s) else int(parsedate_to_datetime(re.sub(r" Z$", " GMT", s)).timestamp())
    except (ValueError, TypeError, OverflowError): return 0


def _offset(s):
    m = re.search(r"([+-])(\d\d):?(\d\d)$", s)
    return (1 if m[1] == "+" else -1) * (int(m[2]) * 3600 + int(m[3]) * 60) if m else 0


def parse_feed(data: bytes, source: str) -> list[dict]:
    """RSS or Atom. A document type or entity declaration ends the parse, so entity tricks cannot run."""
    out, item, tag, text = [], None, "", []
    p = expat.ParserCreate(namespace_separator=" ")

    def refuse(*_): raise ValueError("feed declares a document type")

    def start(n, a):
        nonlocal item, tag, text
        n = n.split(" ")[-1]
        if n in ("item", "entry"): item = {}
        elif item is not None:
            tag, text = n, []
            if n == "link" and a.get("href") and a.get("rel", "alternate") == "alternate": item.setdefault("link", a["href"])

    def end(n):
        nonlocal item, tag
        full, n = n, n.split(" ")[-1]
        if n in ("item", "entry") and item is not None:
            out.append(item); item = None
        elif item is not None and n == tag:
            if (v := "".join(text).strip()) and "mrss" not in full: item.setdefault(n, v[:20000])
            tag = ""

    def chars(s):
        if item is not None and tag: text.append(s)
    p.StartElementHandler, p.EndElementHandler, p.CharacterDataHandler = start, end, chars
    p.StartDoctypeDeclHandler = p.EntityDeclHandler = refuse
    p.Parse(data, True)
    rows = []
    for i in out[:200]:
        t, u, ts = clean(i.get("title", "")), link(i.get("link", "")), when(i.get("pubDate") or i.get("updated") or i.get("published") or i.get("date"))
        if t and u and ts: rows.append({"ts": ts, "title": t[:300], "url": u, "text": clean(i.get("description") or i.get("summary") or "")[:1500], "source": source})
    return rows


def parse_maib(data):
    """Investigation reports: published long after the event, so they carry a note and are never treated as current."""
    return [r | {"official": 1, "note": "Investigation report. The accident itself happened earlier"} for r in parse_feed(data, "UK MAIB")]


def _points(g):
    if not isinstance(g, dict): return
    if g.get("type") == "FeatureCollection":
        for f in g.get("features") or []: yield from _points(f.get("geometry"))
        return
    stack = [g.get("coordinates")]
    while stack:
        c = stack.pop()
        if isinstance(c, list) and len(c) >= 2 and all(isinstance(x, (int, float)) for x in c[:2]):
            if abs(c[1]) <= 90 and abs(c[0]) <= 180: yield c[1], c[0]
        elif isinstance(c, list): stack += c


def parse_niord(data):
    """Danish warnings in force, with their charted position. Routine notices to mariners (dredging, buoy moves) are left out."""
    rows = []
    for m in json.loads(data):
        try:
            if m.get("mainType") != "NW" and m.get("type") != "MISCELLANEOUS_NOTICE" or m.get("status") != "PUBLISHED": continue
            d = (m.get("descs") or [{}])[0]
            parts = m.get("parts") or []
            text = clean(" ".join(x.get("details") or "" for p in parts for x in (p.get("descs") or [])[:1]))
            pts = [q for p in parts for q in _points(p.get("geometry"))]
            title = clean(d.get("title"))
            where = [x for x in title.rstrip(".").split(". ") if x][1:-1]
            rows.append({"ts": int(m["publishDateFrom"] / 1000), "place": where[-1][:60] if where else None, "title": title[:300], "url": f"https://niord.dma.dk/#/message/{re.sub(r'[^0-9a-f-]', '', m['id'])}", "text": text[:1500],
                         "source": "Danish Maritime Authority", "official": 1, "kind_hint": "navigation"} | _centre(pts))
        except (KeyError, TypeError, IndexError): continue
    return [r for r in rows if r["title"]]


def _centre(pts):
    """Middle of the charted points; nothing when they span more than a point can stand for."""
    if not pts: return {}
    la, lo = [p[0] for p in pts], [p[1] for p in pts]
    if max(la) - min(la) > 2 or max(lo) - min(lo) > 3: return {}
    return {"lat": round((max(la) + min(la)) / 2, 4), "lon": round((max(lo) + min(lo)) / 2, 4)}


_COORD = re.compile(r"\b(\d{1,2})-(\d{1,2}(?:\.\d+)?)(?:-(\d{1,2}(?:\.\d+)?))?\s?([NS])[\s,]+(\d{1,3})-(\d{1,2}(?:\.\d+)?)(?:-(\d{1,2}(?:\.\d+)?))?\s?([EW])\b")
_AREA = {"4": "Western North Atlantic", "12": "Eastern North Pacific", "A": "Atlantic", "P": "Pacific", "C": "Arctic"}


def coordinates(text):
    return [((int(a) + float(b) / 60 + float(c or 0) / 3600) * (-1 if d == "S" else 1), (int(e) + float(f) / 60 + float(g or 0) / 3600) * (-1 if h == "W" else 1)) for a, b, c, d, e, f, g, h in _COORD.findall(text)]


def parse_broadcast(data):
    """NAVAREA IV and XII, HYDROLANT, HYDROPAC, HYDROARC. Schema as published by NGA: msgYear, msgNumber, navArea, subregion, text, issueDate (081653Z MAY 2024)."""
    d, rows = json.loads(data), []
    for m in (d.get("broadcast-warn") if isinstance(d, dict) else d) or []:
        try:
            text = clean(m["text"])
            m1 = re.match(r"(\d\d)(\d\d)(\d\d)Z ([A-Z]{3}) (\d{4})", m["issueDate"].strip())
            ts = calendar.timegm(time.strptime(f"{m1[1]} {m1[4].title()} {m1[5]} {m1[2]}:{m1[3]}", "%d %b %Y %H:%M"))
            n = f"{_AREA.get(str(m['navArea']), 'NGA')} warning {int(m['msgNumber'])}/{int(m['msgYear'])}"
            first = re.split(r"(?<=[A-Z)])\.\s", text, maxsplit=2)
            rows.append({"ts": ts, "title": f"{n}: {'. '.join(first[:2])[:200].capitalize()}", "url": "https://msi.nga.mil/NavWarnings#" + f"{m['navArea']}-{int(m['msgNumber'])}-{int(m['msgYear'])}", "text": text[:1500],
                         "source": "NGA broadcast warnings", "official": 1, "kind_hint": "navigation"} | _centre(coordinates(text)))
        except (KeyError, TypeError, ValueError, AttributeError): continue
    return rows


def parse_asam(data):
    """Anti-shipping activity messages: reference, date, latitude, longitude, hostility, victim, description."""
    d, rows = json.loads(data), []
    for m in (d.get("asam") if isinstance(d, dict) else d) or []:
        try:
            ref, ts = re.sub(r"[^\d-]", "", m["reference"]), calendar.timegm(time.strptime(m["date"][:10], "%Y-%m-%d"))
            if time.time() - ts > 120 * 86400: continue
            who, victim = clean(m.get("hostility")), clean(m.get("victim"))
            rows.append({"ts": ts, "title": f"Report {ref}: {who or 'Hostile act'} against {victim or 'a vessel'}"[:300], "url": "https://msi.nga.mil/Piracy#" + ref, "text": clean(m.get("description"))[:1500],
                         "source": "NGA piracy reports", "official": 1, "kind_hint": "piracy" if re.search(r"pirat|robber|boarding|hijack|kidnap", who + " " + (m.get("description") or ""), re.I) else "attack",
                         "lat": float(m["latitude"]), "lon": float(m["longitude"])})
        except (KeyError, TypeError, ValueError): continue
    return rows


def parse_gdelt(data):
    """Headlines only, from thousands of general news sites, so the caller keeps just clear incidents."""
    rows = []
    for a in (json.loads(data) or {}).get("articles") or []:
        try:
            t, u = re.split(r" [|–] (?=[^|–]*$)", clean(re.sub(r"\s+([,.:;!?%’'])", r"\1", a["title"])))[0], link(a["url"])
            if a.get("language") == "English" and t and u: rows.append({"ts": calendar.timegm(time.strptime(a["seendate"], "%Y%m%dT%H%M%SZ")), "title": t[:300], "url": u, "text": "", "source": clean(a.get("domain", ""))[:60] or "GDELT", "loose": 1})
        except (KeyError, TypeError, ValueError): continue
    return rows


PARSERS = {"UK MAIB": parse_maib, "Danish Maritime Authority": parse_niord, "NGA broadcast warnings": parse_broadcast, "NGA piracy reports": parse_asam, "GDELT": parse_gdelt}


def fetch(source: str, state: dict) -> list[dict] | None:
    """Items from one source, None when nothing changed. Raises RuntimeError with a short reason for people."""
    try: data = get(SOURCES[source], state)
    except httpx.TimeoutException: raise RuntimeError("did not answer in time") from None
    except httpx.HTTPError as e: raise RuntimeError(f"could not be reached ({type(e).__name__})") from None
    if data is None: return None
    try: return PARSERS[source](data) if source in PARSERS else parse_feed(data, source)
    except (ValueError, expat.ExpatError, zlib.error, AttributeError, TypeError) as e:
        state.clear()
        raise RuntimeError(f"sent something unreadable ({type(e).__name__})") from None
