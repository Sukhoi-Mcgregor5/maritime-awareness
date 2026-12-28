"""Who owns, manages and meets whom.

Published ownership records are parsed into a throwaway SQLite file, reduced to the parties around ships, and swapped into the
main database in one transaction. Everything else here reads that set, plus what our own AIS analysis has seen.
"""

import asyncio
import json
import logging
import re
import sqlite3
import time
from collections import Counter
from difflib import SequenceMatcher
from email.utils import parsedate_to_datetime
from pathlib import Path

from config import settings
from database import db
from fleet import fleet, norm
from ingestion import ownership
from ontology.entities import FIRM, INSPECTIONS, KINDS, LISTS, UNDATED, authorities, public_text, role
from ontology.geo import in_box
from ontology.models import AREAS, TYPES, flag_of, valid_imo

log = logging.getLogger("links")
_NODE = "(id TEXT PRIMARY KEY, kind TEXT, name TEXT, country TEXT, topics TEXT, lists TEXT, url TEXT, imo INTEGER, mmsi INTEGER, find TEXT, note TEXT, extra TEXT, ships INTEGER)"
_EDGE = "(a TEXT, b TEXT, kind TEXT, role TEXT, source TEXT, start TEXT, end TEXT, seen TEXT, state INTEGER)"      # a owns/runs b; see PAST, NOW, UNDATED_
_LIST = "(node TEXT, source TEXT, authority TEXT, program TEXT, reason TEXT, start TEXT, end TEXT, url TEXT)"
_INDEX = """CREATE INDEX IF NOT EXISTS link_nodes_imo ON link_nodes(imo) WHERE imo>0; CREATE INDEX IF NOT EXISTS link_nodes_mmsi ON link_nodes(mmsi) WHERE mmsi>0;
CREATE INDEX IF NOT EXISTS link_edges_a ON link_edges(a); CREATE INDEX IF NOT EXISTS link_edges_b ON link_edges(b); CREATE INDEX IF NOT EXISTS link_lists_node ON link_lists(node);"""
db.ensure(f"CREATE TABLE IF NOT EXISTS link_nodes{_NODE}; CREATE TABLE IF NOT EXISTS link_edges{_EDGE}; CREATE TABLE IF NOT EXISTS link_lists{_LIST};"
          f"CREATE TABLE IF NOT EXISTS link_wiki(imo INTEGER PRIMARY KEY, ts INTEGER, data TEXT); {_INDEX}")

PAST, NOW, UNDATED_ = 0, 1, 2
CONTROL = ("owner", "manager", "operator")
INSPECTION_DAYS = 540      # ships are inspected roughly yearly, so an older record says little about who runs the ship today
WIKI_DAYS, HUB, MAX_NODES = 30, 12, 250
PEEK = 6                   # ships shown one by one before the rest of a big fleet is folded into a count


# ------------------------------------------------------------------ building the set
def _day(days_ago=0): return time.strftime("%Y-%m-%d", time.gmtime(time.time() - days_ago * 86400))


def load(tmp: sqlite3.Connection, datasets, lines=ownership.lines, duty=.5) -> dict:
    """Parse the files into scratch tables. Sleeps in proportion to the work done, so live tracking keeps the CPU."""
    tmp.executescript("CREATE TABLE n(id,ds,schema,name,country,topics,url,imo,mmsi,alt,note,extra); CREATE TABLE e(ds,schema,a,b,role,start,end,seen); CREATE TABLE s(node,ds,authority,program,reason,start,end,url);")
    put = {"node": "INSERT INTO n VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", "edge": "INSERT INTO e VALUES(?,?,?,?,?,?,?,?)", "list": "INSERT INTO s VALUES(?,?,?,?,?,?,?,?)"}
    dates = {}
    for ds in datasets:
        it = lines(ds)
        dates[ds] = next(it).decode()
        t = time.perf_counter()
        for i, line in enumerate(it):
            for kind, r in ownership.parse(line, ds):
                if kind == "edge" and ds in INSPECTIONS and "ompany" not in r[4] and "lassification" not in r[4]: continue      # who certified it adds nothing here
                if kind == "list" and not LISTS[ds][1]: continue
                tmp.execute(put[kind], r)
            if i % 200 == 199:
                if duty < 1: time.sleep((time.perf_counter() - t) * (1 - duty) / duty)
                t = time.perf_counter()
        tmp.commit()
    return dates


def reduce(tmp: sqlite3.Connection):
    """Keep ships with a link, the parties tied to them, and who owns those parties. Same ship on several lists becomes one."""
    tmp.create_function("roles", 4, lambda *a: json.dumps(role(a[0], a[1], a[2], bool(a[3]))))
    tmp.executescript(f"""
      CREATE INDEX n_id ON n(id); CREATE INDEX s_n ON s(node);
      CREATE TABLE ship AS SELECT id, max(imo) imo FROM n WHERE schema='Vessel' GROUP BY id; CREATE UNIQUE INDEX ship_id ON ship(id);
      CREATE TABLE same AS SELECT s.id, m.keep FROM ship s JOIN (SELECT imo, min(id) keep FROM ship WHERE imo>0 GROUP BY imo HAVING count(*)>1) m ON s.imo=m.imo WHERE s.id!=m.keep;
      UPDATE n SET id=(SELECT keep FROM same WHERE id=n.id) WHERE id IN (SELECT id FROM same); UPDATE s SET node=(SELECT keep FROM same WHERE id=s.node) WHERE node IN (SELECT id FROM same);
      UPDATE e SET a=(SELECT keep FROM same WHERE id=e.a) WHERE a IN (SELECT id FROM same); UPDATE e SET b=(SELECT keep FROM same WHERE id=e.b) WHERE b IN (SELECT id FROM same);
      CREATE TABLE k AS SELECT ds,schema,a,b,role,start,end,seen,1 toship,0 flip FROM e WHERE b IN (SELECT id FROM ship)
        UNION ALL SELECT ds,schema,b,a,role,start,end,seen,1,1 FROM e WHERE a IN (SELECT id FROM ship) AND b NOT IN (SELECT id FROM ship);
      CREATE TABLE p0 AS SELECT DISTINCT a id FROM k WHERE a NOT IN (SELECT id FROM ship); CREATE UNIQUE INDEX p0_id ON p0(id); CREATE INDEX e_b ON e(b);
      INSERT INTO k SELECT ds,schema,a,b,role,start,end,seen,0,0 FROM e WHERE b IN (SELECT id FROM p0) AND a NOT IN (SELECT id FROM ship) AND (schema IN ('Ownership','Directorship') OR a IN (SELECT id FROM p0));
      CREATE TABLE edge(a,b,kind,role,source,start,end,seen,state);
      INSERT INTO edge SELECT a,b,CASE WHEN flip THEN 'other' ELSE json_extract(r,'$[0]') END,json_extract(r,'$[1]') t,ds,min(start),CASE WHEN min(end)='' THEN '' ELSE max(end) END,max(seen),
        CASE WHEN json_extract(r,'$[2]') OR (min(end)!='' AND max(end)<'{_day()}') THEN {PAST} WHEN ds IN ({','.join(repr(x) for x in UNDATED)}) THEN {UNDATED_} ELSE {NOW} END
        FROM (SELECT *, roles(schema,role,ds,toship) r FROM k) WHERE a!=b GROUP BY a,b,t,ds;
      CREATE INDEX edge_b ON edge(b,source,kind);
      UPDATE edge SET state={PAST} WHERE seen!='' AND kind='manager' AND (seen<'{_day(INSPECTION_DAYS)}' OR seen<(SELECT max(x.seen) FROM edge x WHERE x.b=edge.b AND x.kind='manager' AND x.seen!=''));
      UPDATE edge SET state={PAST} WHERE start!='' AND seen='' AND state={NOW} AND kind IN ('owner','manager','operator') AND b IN (SELECT id FROM ship)
        AND start<(SELECT max(x.start) FROM edge x WHERE x.b=edge.b AND x.source=edge.source AND x.role=edge.role);
      DELETE FROM edge WHERE role='Classification society' AND seen<(SELECT max(x.seen) FROM edge x WHERE x.b=edge.b AND x.role=edge.role);
      CREATE TABLE keep AS SELECT a id FROM edge UNION SELECT b FROM edge;""")
    tmp.commit()


def nodes(tmp):
    """One row per party, merged across lists. Reads in id order, so memory stays flat."""
    ships = dict(tmp.execute("SELECT a,count(DISTINCT b) FROM edge WHERE kind!='other' AND b IN (SELECT id FROM ship) GROUP BY a"))
    seen, group = None, []

    def merge(g):
        rank = {d: i for i, d in enumerate(LISTS)}
        g.sort(key=lambda r: rank.get(r["ds"], 99))
        first = lambda k: next((r[k] for r in g if r[k]), None)
        topics = {t for r in g for t in r["topics"].split(";") if t}
        kind = next((KINDS[r["schema"]] for r in g if r["schema"] == "Vessel"), KINDS[g[0]["schema"]])
        firm = [r["ds"] for r in g if "sanction" in r["topics"].split(";") and LISTS.get(r["ds"], ("", ""))[1]]
        extra = {}
        for r in g: extra = json.loads(r["extra"]) | extra
        find = "|".join(dict.fromkeys(norm(x) for r in g for x in [r["name"], *r["alt"].split("|")] if norm(x)))[:500]
        if not firm: topics.discard("sanction")          # a list with no authority behind it does not make a party sanctioned
        return (g[0]["id"], kind, first("name")[:160], first("country") or "", ";".join(sorted(topics)), ";".join(dict.fromkeys(firm)), first("url") or "", first("imo") or 0, first("mmsi") or 0,
                find, public_text(first("note") or "") if kind != "person" else "", json.dumps(extra) if extra else "", ships.get(g[0]["id"], 0))
    for r in tmp.execute("SELECT n.* FROM n JOIN keep USING(id) ORDER BY n.id"):
        if r["id"] != seen and group: yield merge(group); group = []
        seen = r["id"]; group.append(dict(r))
    if group: yield merge(group)


def _batches(rows, n=1000):
    out = []
    for r in rows:
        out.append(r)
        if len(out) == n: yield out; out = []
    if out: yield out


def refresh(datasets=ownership.LINKED + ownership.STATUS, lines=ownership.lines, duty=.5) -> dict:
    """Blocking. Rebuild the whole set, or raise and leave the previous one in place."""
    path = Path(settings.db_path).with_name("links.tmp.db")
    path.unlink(missing_ok=True)
    tmp = sqlite3.connect(path)
    tmp.row_factory = sqlite3.Row
    try:
        for p in ("journal_mode=OFF", "synchronous=OFF", "cache_size=-4000", "temp_store=FILE"): tmp.execute("PRAGMA " + p)
        dates = load(tmp, datasets, lines, duty)
        reduce(tmp)
        per = dict(tuple(r) for r in tmp.execute("SELECT source,count(*) FROM edge GROUP BY 1"))
        old = db.get("links_info") or {}
        for ds, n in (old.get("edges") or {}).items():
            if per.get(ds, 0) < n * .6: raise RuntimeError(f"{ds} shrank from {n} to {per.get(ds, 0)} links; keeping the previous set")
        if sum(per.values()) < 1000: raise RuntimeError("too few links; keeping the previous set")
        db.ensure("".join(f"DROP TABLE IF EXISTS {t}_new; CREATE TABLE {t}_new{c};" for t, c in (("link_nodes", _NODE), ("link_edges", _EDGE), ("link_lists", _LIST))))
        known = "SELECT e.* FROM edge e JOIN (SELECT DISTINCT id FROM n) x ON x.id=e.a JOIN (SELECT DISTINCT id FROM n) y ON y.id=e.b"
        lists = ((r["node"], r["ds"], r["authority"], r["program"][:300], public_text(r["reason"]), r["start"], r["end"], r["url"])
                 for r in tmp.execute("SELECT DISTINCT s.* FROM s JOIN keep ON keep.id=s.node") if r["program"] or r["reason"] or r["start"])
        for t, rows, w in (("link_nodes", nodes(tmp), 13), ("link_edges", (tuple(r) for r in tmp.execute(known)), 9), ("link_lists", lists, 8)):
            for b in _batches(rows):
                db.write(f"INSERT INTO {t}_new VALUES({','.join('?' * w)})", b, many=True)
                time.sleep(.05)
        try: db.ensure("BEGIN;" + "".join(f"DROP TABLE {t}; ALTER TABLE {t}_new RENAME TO {t};" for t in ("link_nodes", "link_edges", "link_lists")) + _INDEX + "COMMIT;")
        except Exception:
            db.ensure("ROLLBACK;")
            raise
        n = db.read("SELECT (SELECT count(*) FROM link_nodes WHERE kind='vessel') ships,(SELECT count(*) FROM link_nodes WHERE kind!='vessel') parties,(SELECT count(*) FROM link_edges) links")[0]
        info = n | {"edges": per, "dates": {k: int(parsedate_to_datetime(v).timestamp()) for k, v in dates.items() if v}}
        db.set("links_info", info); db.set("links_ts", int(time.time()))
        return info
    finally:
        tmp.close(); path.unlink(missing_ok=True)


# ------------------------------------------------------------------ exposure
_POINTS = {"owner": 35, "manager": 30, "operator": 30}


def _why(e, hop=None):
    """Points and wording for one current tie. `e` is ship -> party; `hop` is that party -> its own owner, when only the owner is sanctioned."""
    src, name = LISTS[e["source"]][0], e["pname"]
    who = f"{e['role'] if e['role'] != 'Property in the interest of' else 'Party with an interest'} {name}"
    old = e["state"] == UNDATED_
    tail = f"Role reported by: {src}" + (f", at an inspection on {e['seen']}" if e["seen"] else f", held since {e['start']}" if e["start"] else ", undated, so it may be out of date" if old else "") + "."
    if hop:
        p = 10 if old or e["seen"] or hop["state"] == UNDATED_ else 15
        return p, f"{who} is itself owned or controlled by {hop['pname']}, which is sanctioned by {authorities(hop['lists'].split(';'))}. {tail} Its owner reported by: {LISTS[hop['source']][0]}."
    return 10 if old else 20 if e["seen"] else _POINTS[e["kind"]], f"{who} is sanctioned by {authorities(e['lists'].split(';'))}. {tail}"


def compute_exposure() -> dict[int, dict]:
    """IMO -> strongest tie between a ship that is not itself sanctioned and a sanctioned party in a current, formal role."""
    ties = """SELECT v.imo,e.a,e.kind,e.role,e.source,e.start,e.seen,e.state,p.name pname,p.lists,p.url FROM link_edges e JOIN link_nodes v ON v.id=e.b AND v.kind='vessel' AND v.imo>0 AND v.lists=''
              JOIN link_nodes p ON p.id=e.a AND p.kind!='vessel' WHERE e.kind IN ('owner','manager','operator') AND e.state>0"""
    out: dict[int, dict] = {}

    def add(e, points, reason, path, party, url):
        if valid_imo(e["imo"]) and points > out.get(e["imo"], {"points": 0})["points"]:
            out[e["imo"]] = {"points": points, "reason": reason, "path": path, "party": party, "url": url, "kind": e["kind"], "source": e["source"]}
    for e in db.read(ties + " AND p.lists!=''"): add(e, *_why(e), [e["pname"]], e["a"], e["url"])
    hops: dict[str, list] = {}
    for h in db.read("""SELECT h.b,h.a,h.source,h.state,q.name pname,q.lists,q.url FROM link_edges h JOIN link_nodes q ON q.id=h.a AND q.lists!='' AND q.kind!='vessel'
                        JOIN link_nodes p ON p.id=h.b AND p.kind!='vessel' AND p.lists='' WHERE h.kind='owner' AND h.state>0"""): hops.setdefault(h["b"], []).append(h)
    for e in db.read(ties + " AND p.lists='' AND e.a IN (SELECT b FROM link_edges WHERE kind='owner')"):
        for h in hops.get(e["a"], ()): add(e, *_why(e, h), [e["pname"], h["pname"]], h["a"], h["url"])
    return out


def exposure(imo: int) -> dict | None:
    """{"points": int, "reason": str, "path": [names]} when an unlisted ship is tied to a sanctioned party."""
    return fleet.exposure.get(imo)


def _apply(new: dict):
    """Event loop only."""
    old, fleet.exposure = fleet.exposure, new
    for v in fleet.v.values():
        if v.imo and old.get(v.imo) != new.get(v.imo): fleet.rescore(v)


def _is_sanctioned(v): return bool(v.listing and "sanction" in fleet.listings[v.listing]["risk"].split(";"))


def alert_exposed(now: int, limit=3) -> int:
    """Low-severity lead for ships with a firm tie in an analysed area. A few at a time, so that the first run is not a flood."""
    if not fleet.exposure or not fleet.engine: return 0
    due = [v for v in fleet.v.values() if v.imo in fleet.exposure and v.lat is not None and now - v.ts < 3600 and fleet.exposure[v.imo]["points"] >= 20
           and not _is_sanctioned(v) and not _borrowed(v) and now - fleet.engine.recent.get(("exposure", v.mmsi, None), 0) > 30 * 86400]
    n = 0
    for v in sorted(due, key=lambda v: -fleet.exposure[v.imo]["points"]):
        if n == limit: break
        if not (area := next((k for k, b in AREAS.items() if in_box(v.lat, v.lon, b)), None)): continue
        x = fleet.exposure[v.imo]
        fleet.engine.raise_alert("exposure", v, 1, f"In {area}. {x['reason']}", {"party": x["path"][-1], "source": LISTS[x["source"]][0], "source_url": x["url"],
                                 "note": "The ship itself is not on a sanctions list. A tie to a sanctioned party calls for a check of the current ownership papers."}, cooldown=30 * 86400)
        n += 1
    return n


async def run():
    """Exposure from the stored set at once, a refresh when the set is a day old, and alerts every five minutes."""
    _apply(await asyncio.to_thread(compute_exposure))
    retry = time.time() + 120          # let the feeds connect first
    while True:
        try:
            if settings.live_feeds and time.time() > retry and time.time() - (await asyncio.to_thread(db.get, "links_ts", 0)) > 22 * 3600:
                # Kept in the database: if this work ever ends the process, the next start must not go straight back to it.
                if (wait := 3 * 3600 - abs(time.time() - await asyncio.to_thread(db.get, "links_try", 0))) > 0: retry = time.time() + wait; continue
                await asyncio.to_thread(db.set, "links_try", int(time.time()))
                info = await asyncio.to_thread(refresh)
                log.info("ownership refreshed: %d ships, %d parties, %d links", info["ships"], info["parties"], info["links"])
                _apply(await asyncio.to_thread(compute_exposure))
            alert_exposed(int(time.time()))
        except Exception: log.exception("ownership refresh failed")
        await asyncio.sleep(300)


# ------------------------------------------------------------------ Wikidata, one ship at a time
def _contact(): return settings.ais_contact       # Wikimedia, like Open Waters, asks automated clients for a contact


def wiki(imo: int, fetch=False) -> tuple[dict | None, str]:
    """(facts, state): state is ok, none (no entry), pending, off, or error. Only fetches when asked, never for an invalid IMO."""
    if not valid_imo(imo): return None, "none"
    r = db.read("SELECT ts,data FROM link_wiki WHERE imo=?", (imo,))
    if r and time.time() - r[0]["ts"] < WIKI_DAYS * 86400:
        d = json.loads(r[0]["data"])
        return (d | {"checked": r[0]["ts"]}, "ok") if d else (None, "none")
    if not settings.lookups or not _contact(): return None, "off"
    if not fetch: return None, "pending"
    try: d = ownership.wikidata(imo, _contact())
    except Exception as e:
        log.info("wikidata lookup failed: %s", e)
        return None, "error"
    db.write("INSERT OR REPLACE INTO link_wiki VALUES(?,?,?)", (imo, int(time.time()), json.dumps(d)))
    return (d | {"checked": int(time.time())}, "ok") if d else (None, "none")


# ------------------------------------------------------------------ the graph
def _borrowed(v) -> bool:
    """The ship sends an IMO number that belongs to a listed ship it plainly is not."""
    return bool(v.imo and (m := fleet.match(v)) and m["match"] == "imo?")


def _private(r) -> bool:
    """A person nobody has sanctioned, mostly crew. Naming them beside a sanctioned ship would suggest something no source says."""
    return r["kind"] == "person" and not r["lists"]


class Graph:
    """Collects nodes and edges once each. Ships are keyed by IMO where it is valid, so every source meets at the same node."""

    def __init__(self, limit=MAX_NODES): self.nodes, self.edges, self.limit, self.truncated, self.rows, self.done = {}, {}, limit, False, {}, set()

    def add(self, i, n):
        if i in self.nodes: return True
        if len(self.nodes) >= self.limit: self.truncated = True; return False
        self.nodes[i] = {"id": i} | n
        return True

    def edge(self, a, b, kind, role, source, start="", end="", **x):
        if a in self.nodes and b in self.nodes and a != b: self.edges.setdefault((a, b, kind, role, source), {"a": a, "b": b, "kind": kind, "role": role, "source": source, "source_name": LISTS[source][0], "start": start or None, "end": end or None} | x)

    def ship(self, mmsi=0, imo=0, name="", row=None):
        """Add a ship from the live fleet, a published record, or just a number. Returns its node id."""
        if row: imo, mmsi, name = row["imo"], row["mmsi"], row["name"]
        own = fleet.v.get(mmsi) if not row else None
        if own and _borrowed(own): imo = 0                          # another ship's number: none of that ship's records may attach here
        good = valid_imo(imo)
        v = own if own and own.imo == imo else fleet.v.get(fleet.by_imo.get(imo, 0)) if good else None       # two ships may send one number: open on the one asked for
        if v and v is not own and _borrowed(v): v = None
        v = v or (fleet.v.get(mmsi) if not good or not row else None)
        if v and good and v.imo != imo: v = None                     # the number moved to another hull
        if v and not (v is own and _borrowed(v)): imo, good = v.imo, valid_imo(v.imo)
        i = f"imo:{imo}" if good else row["id"] if row else f"mmsi:{mmsi}"
        if row is None and good and i not in self.nodes: row = next(iter(db.read("SELECT * FROM link_nodes WHERE imo=? AND kind='vessel'", (imo,))), None)
        if row: self.rows[i] = row["id"]
        m = fleet.match(v) if v else None
        topics = set(row["topics"].split(";") if row and row["topics"] else ()) | set(m["risk"].split(";") if m and m["match"] in FIRM else ())
        number = v.mmsi if v else mmsi or None
        n = {"kind": "vessel", "name": (v and v.name) or name or (f"IMO {imo}" if good else f"MMSI {mmsi}"), "country": flag_of(number) if number else (row or {}).get("country", ""), "topics": sorted(topics),
             "url": (row or {}).get("url") or (m or {}).get("url") or None, "mmsi": number, "imo": imo if good else None, "risk": v.risk if v else None, "live": bool(v and v.lat is not None and time.time() - v.ts < settings.live_hours * 3600),
             "sanctioned": "sanction" in topics, "type": TYPES[v.type] if v else None, "lists": row["lists"].split(";") if row and row["lists"] else []}
        return i if self.add(i, n) else None

    def party(self, r):
        n = {k: r[k] for k in ("kind", "name", "country")} | {"topics": r["topics"].split(";") if r["topics"] else [], "url": r["url"] or None, "mmsi": None, "imo": None, "risk": None,
                                                               "sanctioned": bool(r["lists"]), "lists": r["lists"].split(";") if r["lists"] else [], "ships": r["ships"]}
        return r["id"] if self.add(r["id"], n) else None

    # each expand_* adds what is one step away and returns the ids worth following further
    def expand_ship(self, i):
        out, n = [], self.nodes[i]
        if key := self.rows.get(i):
            for r in db.read("SELECT p.*,e.kind ek,e.role,e.source,e.start,e.end,e.seen,e.state FROM link_edges e JOIN link_nodes p ON p.id=e.a WHERE e.b=? AND p.kind!='vessel' ORDER BY e.state=0,e.kind='other',p.lists=''", (key,)):
                if _private(r) or not self.party(r): continue
                self.edge(r["id"], i, r["ek"], r["role"], r["source"], r["start"] or r["seen"], r["end"], state=("former", "current", "undated")[r["state"]], seen=r["seen"] or None, basis="reported")
                if r["ek"] in CONTROL and r["state"] != PAST: out.append(r["id"])
        if n["imo"] and (w := wiki(n["imo"])[0]):
            for k in ("owner", "operator"):
                for o in w.get(k, []):
                    j = "wd:" + o["id"]
                    if self.add(j, {"kind": "company", "name": o["name"], "country": "", "topics": [], "url": f"https://www.wikidata.org/wiki/{o['id']}", "mmsi": None, "imo": None, "risk": None, "sanctioned": False, "lists": []}):
                        past = bool(o["end"] and o["end"] < _day())
                        self.edge(j, i, k, k.capitalize(), "wikidata", o["start"], o["end"], state="former" if past else "undated", basis="reported")
        if m := n["mmsi"]: out += self.seen_by_us(i, m, n["imo"])
        return out

    def seen_by_us(self, i, m, imo):
        """Meetings and earlier identities from our own detection."""
        out, pairs = [], {}
        for a in db.read("SELECT mmsi,mmsi2,ts,ended,name,details FROM alerts WHERE type='sts' AND (mmsi=? OR mmsi2=?) AND mmsi2 IS NOT NULL AND coalesce(disposition,'')!='false_positive' ORDER BY ts DESC LIMIT 60", (m, m)):
            pairs.setdefault(a["mmsi2"] if a["mmsi"] == m else a["mmsi"], []).append(a)
        for o, xs in pairs.items():
            name = json.loads(xs[0]["details"] or "{}").get("with") if xs[0]["mmsi"] == m else xs[0]["name"]
            if j := self.ship(mmsi=o, imo=fleet.v[o].imo if o in fleet.v else 0, name=name or ""):
                a, b = sorted((i, j))
                self.edge(a, b, "meeting", "Alongside at sea" + (f", {len(xs)} times" if len(xs) > 1 else ""), "ais", _iso(xs[-1]["ts"]), _iso(xs[0]["ts"]), state="current", basis="inferred")
                out.append(j)
        for r in earlier(m):
            if r["field"] == "name":
                j = f"name:{m}:{norm(r['old'])}"
                ok = self.add(j, {"kind": "other", "name": r["old"], "country": "", "topics": [], "url": None, "mmsi": None, "imo": None, "risk": None, "sanctioned": False, "lists": [], "note": "Earlier broadcast name"})
            else: ok = j = self.ship(imo=int(r["old"]))
            if ok: self.edge(i, j, "identity", "Earlier broadcast name" if r["field"] == "name" else "Broadcast this IMO number before", "ais", "", _iso(r["ts"]), state="former", basis="reported")
        for v in db.read("SELECT mmsi,name FROM vessels WHERE imo=? AND mmsi!=? LIMIT 6", (imo, m)) if imo else ():
            j = f"mmsi:{v['mmsi']}"
            if self.add(j, {"kind": "vessel", "name": v["name"] or j, "country": flag_of(v["mmsi"]), "topics": [], "url": None, "mmsi": v["mmsi"], "imo": imo, "risk": fleet.v[v["mmsi"]].risk if v["mmsi"] in fleet.v else None, "sanctioned": False, "lists": []}):
                self.edge(i, j, "identity", "Same IMO number, other MMSI", "ais", state="current", basis="reported")
        return out

    def expand_party(self, i, fold=True, limit=MAX_NODES):
        out = []
        for r in db.read("SELECT p.*,e.a ea,e.b eb,e.kind ek,e.role,e.source,e.start,e.end,e.state FROM link_edges e JOIN link_nodes p ON p.id=CASE WHEN e.a=:i THEN e.b ELSE e.a END WHERE (e.a=:i OR e.b=:i) AND p.kind!='vessel' ORDER BY p.lists='',e.state=0 LIMIT 60", {"i": i}):
            if not _private(r) and self.party(r):
                self.edge(r["ea"], r["eb"], r["ek"], r["role"], r["source"], r["start"], r["end"], state=("former", "current", "undated")[r["state"]], basis="reported")
                if r["ek"] == "owner" and r["eb"] == i and r["state"] != PAST: out.append(r["id"])
        ships = {}
        for r in db.read("SELECT v.*,e.kind ek,e.role,e.source,e.start,e.end,e.seen,e.state FROM link_edges e JOIN link_nodes v ON v.id=e.b AND v.kind='vessel' WHERE e.a=? AND (e.kind!='other' OR ?)", (i, not fold)): ships.setdefault(r["id"], []).append(r)
        rest = [k for k in ships if self._id(ships[k][0]) not in self.nodes]
        rest.sort(key=lambda k: self._interest(ships[k]))
        show = rest if len(rest) <= (HUB if fold else limit) else rest[:PEEK if fold else limit]
        hidden = rest[len(show):]
        for k in [k for k in ships if k not in rest] + show:
            if j := self.ship(row=ships[k][0]):
                for r in ships[k]: self.edge(i, j, r["ek"], r["role"], r["source"], r["start"] or r["seen"], r["end"], state=("former", "current", "undated")[r["state"]], seen=r["seen"] or None, basis="reported")
        if hidden:
            c, k = f"more:{i}", Counter(x["ek"] for h in hidden for x in ships[h][:1]).most_common(1)[0][0]
            if self.add(c, {"kind": "other", "cluster": len(hidden), "party": i, "name": f"{len(hidden)} more ships", "country": "", "topics": [], "url": None, "mmsi": None, "imo": None, "risk": None, "lists": [], "sanctioned": False, "listed": sum(bool(ships[h][0]["lists"]) for h in hidden)}):
                self.edge(i, c, k, "Rest of its fleet", ships[hidden[0]][0]["source"], state="current", basis="reported")
        return out

    def _id(self, r): return f"imo:{r['imo']}" if valid_imo(r["imo"]) else r["id"]

    def _interest(self, rs):
        """Ships we can see now first, then current ties, then listed ones."""
        v = fleet.v.get(fleet.by_imo.get(rs[0]["imo"], 0))
        return (v is None, -(v.risk if v else 0), min(r["state"] == PAST for r in rs), not rs[0]["lists"], rs[0]["name"])

    def grow(self, i, depth):
        front = [i]
        for _ in range(depth):
            nxt = []
            for j in front:
                if j in self.done or j not in self.nodes: continue
                self.done.add(j)
                nxt += self.expand_ship(j) if self.nodes[j]["kind"] == "vessel" else self.expand_party(j) if not j.startswith(("wd:", "name:", "more:")) else []
            front = nxt

    def out(self):
        known = set(self.nodes)
        return {"nodes": list(self.nodes.values()), "edges": [e for e in self.edges.values() if e["a"] in known and e["b"] in known], "truncated": self.truncated}


def _iso(ts): return time.strftime("%Y-%m-%d", time.gmtime(ts))


def earlier(mmsi: int) -> list[dict]:
    """Names and valid IMO numbers this ship broadcast before, without radio garble and small respellings."""
    out, seen = [], set()
    now = norm(fleet.v[mmsi].name) if mmsi in fleet.v else ""
    for r in db.read("SELECT max(ts) ts,field,old,new FROM identity WHERE mmsi=? AND field IN ('name','imo') GROUP BY field,old ORDER BY 1 DESC LIMIT 40", (mmsi,)):
        if r["field"] == "imo":
            if r["old"].isdigit() and valid_imo(int(r["old"])) and int(r["old"]) != getattr(fleet.v.get(mmsi), "imo", 0): out.append(r)
            continue
        k = norm(r["old"])
        if len(k) < 3 or "%" in r["old"] or not re.search("[A-Z]{2}", k): continue          # net buoys put their battery level in the name
        if any(k in x or x in k or SequenceMatcher(None, k, x).ratio() > .75 for x in ({now or norm(r["new"])} | seen) if x): continue
        seen.add(k); out.append(r)
    return out[:8]


def graph(mmsi: int, depth: int = 2) -> dict:
    """{"nodes": [{id, kind: vessel|company|person|other, name, country, topics: [str], url, mmsi, imo, risk}], "edges": [{a, b, kind: owner|manager|operator|meeting|identity|other, role, source, start, end}], "truncated": bool}"""
    g, v = Graph(), fleet.v.get(mmsi)
    if v is None:
        r = db.read("SELECT imo,name FROM vessels WHERE mmsi=?", (mmsi,))
        imo, name = (r[0]["imo"] or 0, r[0]["name"]) if r else (0, "")
    else: imo, name = v.imo, v.name
    i, how = g.ship(mmsi, imo, name), None
    n = g.nodes[i]
    n |= {"mmsi": mmsi, "root": True, "country": flag_of(mmsi)}
    if v and _borrowed(v): how = "imo?"
    elif i in g.rows: how = "imo"
    elif not valid_imo(imo) and (r := db.read("SELECT * FROM link_nodes WHERE mmsi=? AND kind='vessel'", (mmsi,))):
        g.rows[i], how = r[0]["id"], "mmsi"          # MMSIs get reassigned, so this stays unconfirmed
    g.grow(i, max(1, min(3, depth)))
    return g.out() | {"root": i, "match": how}


def info() -> dict:
    """How current the stored records are."""
    i = db.get("links_info") or {}
    d = i.get("dates") or {}
    return {"checked": db.get("links_ts"), "oldest": min(d.values(), default=None), "ships": i.get("ships", 0), "parties": i.get("parties", 0), "sources": [{"name": LISTS[k][0], "updated": t} for k, t in d.items()]}


def entity(i: str) -> dict | None:
    """One party (or a ship we have no signal from): what is published about it, its fleet, and its immediate neighbourhood."""
    r = db.read("SELECT * FROM link_nodes WHERE imo=? AND kind='vessel'", (int(i[4:]),)) if re.fullmatch(r"imo:\d{7}", i) else db.read("SELECT * FROM link_nodes WHERE id=?", (i,))
    if not r or _private(r[0]): return None
    r = r[0]
    g = Graph()
    ship = r["kind"] == "vessel"
    k = g.ship(row=r) if ship else g.party(r)
    g.expand_ship(k) if ship else g.expand_party(k, fold=False)
    now = _day()
    listings = [{**x, "source": LISTS[x["source"]][0], "ended": bool(x["end"] and x["end"] < now)} for x in db.read("SELECT source,authority,program,reason,start,end,url FROM link_lists WHERE node=? ORDER BY end!='',start DESC LIMIT 40", (r["id"],))]
    if r["kind"] == "person" and not r["lists"]: listings = []
    for x in listings:
        if not x["authority"].isascii(): x["authority"] = ""          # the source name says it in English
    listings = list({(x["source"], x["program"], x["reason"], x["start"]): x for x in reversed(listings)}.values())[::-1]
    vs = []
    for e in g.edges.values():
        if ship or e["a"] != k or g.nodes[e["b"]]["kind"] != "vessel": continue
        n, v = g.nodes[e["b"]], fleet.v.get(g.nodes[e["b"]]["mmsi"] or 0)
        live = v and n["live"]
        vs.append({x: n[x] for x in ("id", "name", "mmsi", "imo", "risk", "sanctioned", "country", "type")} | {"role": e["role"], "state": e["state"], "since": e["start"], "seen": e.get("seen"), "source": e["source_name"],
                   "lat": v.lat if live else None, "lon": v.lon if live else None, "ts": v.ts if live else None})
    best = {}
    for x in vs:
        o = best.setdefault(x["id"], x)
        if o is not x and x["role"] not in o["role"].split(", "): o["role"] += ", " + x["role"]
        if x["state"] == "current": o["state"] = "current"
    return {"node": g.nodes[k] | {"note": r["note"], "extra": json.loads(r["extra"] or "{}"), "os_url": None if ":" in r["id"] else f"https://www.opensanctions.org/entities/{r['id']}/"},
            "authorities": authorities(r["lists"].split(";")), "listings": listings, "fleet": sorted(best.values(), key=lambda x: (x["ts"] is None, x["state"] != "current", -(x["risk"] or 0), x["name"])), "graph": g.out() | {"root": k}, "info": info()}


def search(q: str, limit=25) -> list[dict]:
    """Companies, sanctioned people and ships on record. People who are not sanctioned (crew, mostly) are reachable from their ship only."""
    k = norm(q)
    if len(k) < 2: return []
    num = int(n) if len(n := k.removeprefix("IMO")) == 7 and n.isdecimal() else -1
    return [r | {"lists": [LISTS[x][0] for x in r["lists"].split(";") if x], "sanctioned": bool(r["lists"]), "id": f"imo:{r['imo']}" if r["kind"] == "vessel" and valid_imo(r["imo"]) else r["id"]} for r in db.read(
        "SELECT id,kind,name,country,lists,imo,ships FROM link_nodes WHERE (instr(find,?)>0 OR imo=?) AND (kind!='person' OR lists!='') ORDER BY instr('|'||find,'|'||?)=0,kind='vessel',lists='',ships DESC,name LIMIT ?", (k, num, k, limit))]
