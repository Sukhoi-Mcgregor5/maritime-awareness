"""Ownership graph: parsing, reduction, exposure rules and the API's promises, on a small invented set of records."""

import asyncio
import json
import os
import tempfile
import time

os.environ.setdefault("DB_PATH", tempfile.mkdtemp() + "/t.db")
os.environ["COOKIE_SECURE"] = "false"
os.environ["LIVE_FEEDS"] = "false"
os.environ["LOOKUPS"] = "false"

import pytest
from config import settings
from database import db
from detection import links
from detection.engine import Engine
from fleet import fleet
from ingestion import ownership
from ontology.entities import authorities, public_text, role
from ontology.models import valid_imo

DAY = lambda n: time.strftime("%Y-%m-%d", time.gmtime(time.time() - n * 86400))


def imo(n):
    """The n-th valid IMO number of an invented series."""
    d = f"{900000 + n:06d}"
    return int(d + str(sum(int(c) * w for c, w in zip(d, range(7, 1, -1))) % 10))


def ent(i, schema, name="", **p): return json.dumps({"id": i, "caption": name, "schema": schema, "properties": {"name": [name]} | {k: v if isinstance(v, list) else [v] for k, v in p.items()}}).encode()
def ship(i, n, **p): return ent(i, "Vessel", i.upper(), imoNumber=f"IMO{imo(n)}", **p)
def link(a, b, r, **p): return ent(f"{a}-{b}-{r}", "UnknownLink", subject=a, object=b, role=r, **p)
def own(a, b, r="owner", **p): return ent(f"{a}-{b}-{r}", "Ownership", owner=a, asset=b, role=r, **p)


FILES = {
    "ua_war_sanctions": [
        ship("s1", 1), ship("s2", 2), ship("s3", 3), ship("s4", 4), ship("s5", 5), ship("s6", 6), ship("s9", 9, mmsi="511000009"), ship("s10", 10),
        ent("bad", "Company", "BAD LINE", topics="poi", country="hk"), ent("mid", "Company", "MIDDLE LTD"), ent("top", "Company", "TOP HOLDING"), ent("clean", "Company", "CLEAN LTD"),
        ent("capt", "Person", "A Captain", topics="poi", birthDate="1970-01-01", passportNumber="X1234567", citizenship="in"), ent("boss", "Person", "Big Boss", topics="poi"),
        own("bad", "s1", startDate="2024-01-01"), own("bad", "s2", startDate="2020-01-01"), own("clean", "s2", startDate="2025-01-01"),
        link("bad", "s3", "Former owner"), link("capt", "s4", "captain"), link("bad", "s4", "P&I Club"), link("bad", "s4", "related-to"),
        own("mid", "s5", startDate="2023-01-01"), own("top", "mid", ""), link("bad", "s6", "commerce manager", startDate="2023-01-01", endDate="2024-01-01"),
        link("bad", "s9", "security manager"), own("bad", "s10")],
    "us_ofac_sdn": [ent("bad", "Company", "BAD LINE CO", topics="sanction"), ent("top", "Company", "TOP HOLDING", topics="sanction"), ent("boss", "Person", "Big Boss", topics="sanction"),
                    ent("x10", "Vessel", "S10 OTHER LIST", imoNumber=f"IMO{imo(10)}", topics="sanction"), own("boss", "bad", "Owned or Controlled By"),
                    ent("l1", "Sanction", entity="bad", authority="OFAC", program="TEST", reason="Moves oil. DOB 01 Jan 1960; passport 12345678.", startDate="2024-05-01", sourceUrl="https://example.org/x")],
    "tokyo_mou_detention": [ship("s1", 1), ship("s7", 7), ship("s8", 8), link("bad", "s7", "Company", date=DAY(100)), link("clean", "s7", "Company", date=DAY(30)), link("bad", "s8", "Company", date=DAY(40)),
                            link("bad", "s8", "Related Recognised Organization", date=DAY(40))],
    "kp_rusi_reports": [ent("rk", "Company", "ONLY RESEARCH", topics="sanction"), ship("s20", 20), link("bad", "s20", "Owner"), ship("s21", 21), link("rk", "s21", "Owner"), ship("s22", 22), link("bad", "s22", "Controlled by OMM")],
}
FLEET = [x for n in range(1100) for x in (ship(f"f{n}", 1000 + n), own("big", f"f{n}"))] + [ent("big", "Company", "BIG FLEET SA")]


def lines(ds):
    yield b"Sun, 27 Dec 2026 12:00:00 GMT"
    yield from FILES.get(ds, []) + (FLEET if ds == "ua_war_sanctions" else [])
    yield b"not json at all"


def rebuild(**k): return links.refresh(("ua_war_sanctions", "us_ofac_sdn", "tokyo_mou_detention", "kp_rusi_reports"), k.get("lines", lines), duty=1)


@pytest.fixture
def g():
    keep = (fleet.v, fleet.by_imo, fleet.exposure, fleet.engine, fleet.listings, fleet.l_imo, fleet.l_mmsi)
    for t in ("alerts", "vessels", "identity", "link_nodes", "link_edges", "link_lists", "link_wiki"): db.write(f"DELETE FROM {t}")
    db.write("DELETE FROM kv WHERE k LIKE 'links%'")
    fleet.v, fleet.by_imo, fleet.exposure, fleet.listings, fleet.l_imo, fleet.l_mmsi = {}, {}, {}, {}, {}, {}
    fleet.engine = Engine(fleet)
    rebuild()
    yield fleet
    fleet.v, fleet.by_imo, fleet.exposure, fleet.engine, fleet.listings, fleet.l_imo, fleet.l_mmsi = keep


def sail(m, n=0, name="X", lat=26.0, lon=56.5):
    from ontology.models import Vessel
    v = fleet.v[m] = Vessel(m)
    v.imo, v.name, v.lat, v.lon, v.ts, v.static_ts = imo(n) if n else 0, name, lat, lon, int(time.time()), int(time.time())
    if n: fleet.by_imo[v.imo] = m
    return v


def test_roles():
    assert role("UnknownLink", "Owner, ship manager and operator", "kp_rusi_reports") == ("owner", "Owner, ship manager and operator", False)
    assert role("UnknownLink", "Former registered owner", "kp_rusi_reports")[::2] == ("owner", True)
    assert role("UnknownLink", "commerce manager", "ua_war_sanctions")[:2] == ("manager", "Commercial manager")
    assert role("UnknownLink", "Document of Compliance holder", "kp_rusi_reports")[0] == "manager"
    assert role("Ownership", "Property in the interest of", "us_ofac_sdn")[0] == "owner"
    for vague in ("Controlled by OMM", "captain", "P&I Club", "Insurance provider", "Associated (unconfirmed)", "related-to", "", "Owner and operator (unconfirmed)", "Shared address", "Crew member"):
        assert role("UnknownLink", vague, "kp_rusi_reports")[0] == "other", vague
    assert role("Directorship", "Owner", "us_ofac_sdn")[0] == "other"
    assert authorities({"us_ofac_sdn", "eu_journal_sanctions", "ua_war_sanctions"}) == "the United States, the European Union and Ukraine"
    assert valid_imo(imo(1)) and valid_imo(imo(1099))


def test_private_details_never_stored(g):
    assert public_text("Runs the fleet. Born 1 May 1960. Passport 123.") == "Runs the fleet."
    dump = json.dumps([db.read(f"SELECT * FROM {t}") for t in ("link_nodes", "link_lists", "link_edges")])
    assert "1970-01-01" not in dump and "X1234567" not in dump and "Jan 1960" not in dump and "12345678" not in dump and "Moves oil." in dump


def test_exposure_rules(g):
    x = links.compute_exposure()
    assert x[imo(1)]["points"] == 35 and "BAD LINE" in x[imo(1)]["reason"] and "United States" in x[imo(1)]["reason"] and "Ukraine war sanctions portal" in x[imo(1)]["reason"]
    assert x[imo(5)]["points"] == 15 and x[imo(5)]["path"] == ["MIDDLE LTD", "TOP HOLDING"]          # one ownership hop away
    assert x[imo(9)]["points"] == 30 and x[imo(8)]["points"] == 20 and x[imo(20)]["points"] == 10
    assert "out of date" in x[imo(20)]["reason"]
    # sold on, formerly owned, crew/insurer/related, ended, replaced at a later inspection, sanctioned itself, research-only label, vague role
    for n in (2, 3, 4, 6, 7, 10, 21, 22): assert imo(n) not in x, n
    assert all(10 <= e["points"] <= 35 for e in x.values())


def test_same_ship_on_two_lists_is_one(g):
    r = db.read("SELECT * FROM link_nodes WHERE imo=?", (imo(10),))
    assert len(r) == 1 and r[0]["lists"] == "us_ofac_sdn"
    assert len(db.read("SELECT * FROM link_nodes WHERE imo=?", (imo(1),))) == 1


def test_refresh_is_all_or_nothing(g):
    n = db.read("SELECT count(*) n FROM link_edges")[0]["n"]
    with pytest.raises(RuntimeError, match="keeping the previous"): rebuild(lines=lambda ds: iter([b"", *FILES.get(ds, [])]))
    def broken(ds):
        yield b""
        yield FILES["ua_war_sanctions"][0]
        raise OSError("connection lost")
    with pytest.raises(OSError): rebuild(lines=broken)
    assert db.read("SELECT count(*) n FROM link_edges")[0]["n"] == n
    assert not [f for f in os.listdir(os.path.dirname(settings.db_path)) if f.startswith("links.tmp")]
    rebuild(); assert db.read("SELECT count(*) n FROM link_edges")[0]["n"] == n


def test_graph(g):
    sail(511000001, 1, "ALPHA"); sail(511000002, 2, "BRAVO"); sail(511000003, 0, "NO IMO")
    db.write("INSERT INTO alerts(ts,type,mmsi,mmsi2,name,details) VALUES(?,'sts',511000001,511000003,'ALPHA','{}')", (int(time.time()),))
    db.write("INSERT INTO alerts(ts,type,mmsi,mmsi2,name,details,disposition) VALUES(?,'sts',511000001,511000002,'ALPHA','{}','false_positive')", (int(time.time()),))
    for old, field in (("OLD PRIDE", "name"), ("ALPHAA", "name"), ("AB-12%", "name"), (str(imo(50)), "imo"), ("1234", "imo")): db.write("INSERT INTO identity(mmsi,ts,field,old,new) VALUES(511000001,1,?,?,'ALPHA')", (field, old))
    r = links.graph(511000001, 2)
    ids = {n["id"]: n for n in r["nodes"]}
    assert r["root"] == f"imo:{imo(1)}" and r["match"] == "imo" and all(e["a"] in ids and e["b"] in ids for e in r["edges"])
    assert ids["bad"]["sanctioned"] and not ids[r["root"]]["sanctioned"] and "boss" in ids
    met = [e for e in r["edges"] if e["kind"] == "meeting"]
    assert len(met) == 1 and "mmsi:511000003" in (met[0]["a"], met[0]["b"])
    assert {n["name"] for n in r["nodes"] if n["id"].startswith("name:")} == {"OLD PRIDE"} and f"imo:{imo(50)}" in ids
    assert f"imo:{imo(2)}" in ids                                                                     # sister ship through the shared owner
    assert "bad" in {n["id"] for n in links.graph(511000001, 1)["nodes"]} and "boss" not in {n["id"] for n in links.graph(511000001, 1)["nodes"]}
    assert links.graph(511999999, 2)["edges"] == []


def test_big_fleet_folds_and_caps(g):
    sail(511000100, 1000, "ONE OF MANY")
    r = links.graph(511000100, 3)
    c = [n for n in r["nodes"] if n.get("cluster")]
    assert len(c) == 1 and c[0]["cluster"] == 1100 - 1 - links.PEEK and len(r["nodes"]) < 20
    e = links.entity("big")
    assert len(e["graph"]["nodes"]) == links.MAX_NODES and e["graph"]["truncated"]
    assert e["node"]["ships"] == 1100


def test_mmsi_match_is_unconfirmed(g):
    sail(511000009, 0, "S9")
    r = links.graph(511000009, 1)
    assert r["match"] == "mmsi" and "bad" in {n["id"] for n in r["nodes"]}
    g.exposure = links.compute_exposure(); g.rescore(g.v[511000009])
    assert not any("sanctioned by" in w for _, w in g.rescore(g.v[511000009])[1])
    sail(511000009, 60, "OTHER HULL")
    assert links.graph(511000009, 1)["match"] is None


def test_entity_and_search(g):
    sail(511000001, 1, "ALPHA")
    e = links.entity("bad")
    assert e["authorities"] == "the United States" and e["listings"][0]["reason"] == "Moves oil." and e["listings"][0]["url"].startswith("https://")
    f = {x["id"]: x for x in e["fleet"]}
    assert f[f"imo:{imo(1)}"]["lat"] == 26.0 and f[f"imo:{imo(8)}"]["lat"] is None and f[f"imo:{imo(3)}"]["state"] == "former"
    assert links.entity(f"imo:{imo(8)}")["node"]["name"] == "S8" and links.entity("nope") is None
    assert links.search("bad line")[0]["id"] == "bad" and links.search("%") == [] and links.search("a captain") == [] and links.search("big boss")[0]["id"] == "boss"
    assert links.search(f"IMO{imo(8)}")[0]["id"] == f"imo:{imo(8)}"


def test_alerts_are_few_and_not_repeated(g):
    for n in range(8): sail(511000200 + n, 1, f"V{n}")
    sail(511000300, 5, "WEAK TIE"); sail(511000301, 1, "FAR AWAY", 45.0, -35.0)
    async def go():
        links._apply(links.compute_exposure())
        assert g.v[511000200].risk >= 35
        return [links.alert_exposed(int(time.time())) for _ in range(4)]
    assert asyncio.run(go()) == [3, 3, 2, 0]
    got = [g.engine.queue.get_nowait() for _ in range(g.engine.queue.qsize())]
    assert {a[1] for a in got} == {"exposure"} and max(a[2] for a in got) == 1 and "WEAK TIE" not in {a[5] for a in got}
    asyncio.run(_clear()); assert g.v[511000200].risk < 35


async def _clear(): links._apply({})


WIKI = {"results": {"bindings": [{"s": {"value": "http://www.wikidata.org/entity/Q1"}, "p": {"value": f"http://www.wikidata.org/prop/{p}"}, "v": {"value": v}, "vLabel": {"value": lab}, "rank": {"value": "http://wikiba.se/ontology#" + rank}} for p, v, lab, rank in (
    ("P127", "http://www.wikidata.org/entity/Q5", "Some Owner", "NormalRank"), ("P127", "http://www.wikidata.org/entity/Q6", "Wrong Owner", "DeprecatedRank"), ("P137", "http://www.wikidata.org/entity/Q7", "Q7", "NormalRank"),
    ("P1093", "219079", "219079", "NormalRank"), ("P18", "http://commons.wikimedia.org/wiki/Special:FilePath/A%20ship.jpg", "x", "NormalRank"))]}}


def test_wikidata(g, monkeypatch):
    f = ownership.parse_wiki(WIKI)
    assert [o["name"] for o in f["owner"]] == ["Some Owner"] and "operator" not in f and f["gross"] == 219079 and f["image"].startswith("https://commons.wikimedia.org/") and "File:A_ship.jpg" in f["image_page"]
    assert ownership.parse_wiki({"results": {"bindings": []}}) == {}
    calls = []
    monkeypatch.setattr(ownership, "wikidata", lambda i, contact: calls.append(contact) or f)
    assert links.wiki(imo(1), True) == (None, "off") and not calls                 # lookups are off in tests
    monkeypatch.setattr(settings, "lookups", True)
    assert links.wiki(imo(1), True) == (None, "off") and not calls                 # and Wikimedia refuses clients without a contact
    monkeypatch.setattr(links, "_contact", lambda: "https://example.org")
    assert links.wiki(imo(1))[1] == "pending" and links.wiki(imo(1), True)[1] == "ok" and links.wiki(imo(1), True)[1] == "ok" and len(calls) == 1
    sail(511000001, 1, "ALPHA"); assert "wd:Q5" in {n["id"] for n in links.graph(511000001, 1)["nodes"]}
    monkeypatch.setattr(ownership, "wikidata", lambda i, contact: calls.append(i) or {}); links.wiki(imo(2), True); links.wiki(imo(2), True)
    assert len(calls) == 2 and links.wiki(imo(2)) == (None, "none")                # misses are cached too
    def down(i, contact): raise ownership.Busy("no")
    monkeypatch.setattr(ownership, "wikidata", down); assert links.wiki(imo(3), True) == (None, "error")
    assert links.wiki(1234568, True) == (None, "none")


def test_endpoints(g):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from api import links as api
    from api.auth import current
    app = FastAPI(); app.include_router(api.router, prefix="/api"); c = TestClient(app)
    assert c.get("/api/links/search?q=bad").status_code == 401
    app.dependency_overrides[current] = lambda: {"name": "t", "role": "viewer"}
    sail(511000001, 1, "ALPHA")
    assert c.get("/api/links/search?q=bad").json()[0]["name"].startswith("BAD LINE") and c.get("/api/links/entity/nope").status_code == 404
    r = c.get("/api/links/511000001").json()
    assert {"nodes", "edges", "truncated", "root", "exposure", "facts", "facts_state", "info"} <= r.keys() and c.get("/api/links/511000001?depth=9").status_code == 422


def test_a_borrowed_number_brings_no_owners(g):
    """A small boat sending a sanctioned tanker's IMO number must not inherit its owners, listing or score, whichever was heard last."""
    fleet.set_listings([{"id": "s1", "imo": imo(1), "mmsi": 511000001, "name": "S1", "risk": "sanction", "datasets": "us_ofac_sdn", "flag": "", "url": "", "aliases": ""}])
    tanker = sail(511000001, 1, "S1"); tanker.length = 250
    boat = sail(563000001, 1, "FAIR WINDS"); boat.length = 14                       # heard last, so it holds the number
    fleet.exposure = {imo(1): {"points": 45, "reason": "Owned by BAD LINE", "path": ["BAD LINE"], "source": "ua_war_sanctions", "url": ""}}
    x = links.graph(563000001, 2); me = next(n for n in x["nodes"] if n["id"] == x["root"])
    assert x["match"] == "imo?" and me["name"] == "FAIR WINDS" and not me["sanctioned"] and not any(n["kind"] == "company" for n in x["nodes"])
    y = links.graph(511000001, 2); me = next(n for n in y["nodes"] if n["id"] == y["root"])
    assert me["name"] == "S1" and me["sanctioned"] and "bad" in {n["id"] for n in y["nodes"]}
    fleet.rescore(tanker); factors = fleet.rescore(boat)[1]
    assert "BAD LINE" not in str(factors) and boat.risk < 20 and links.alert_exposed(int(time.time())) == 0


def test_two_ships_with_one_number_open_on_the_one_asked_for(g):
    sail(511000001, 1, "HELEN"); sail(511000002, 1, "GAS PACIFIC")
    for m, name in ((511000001, "HELEN"), (511000002, "GAS PACIFIC")):
        x = links.graph(m, 1); assert next(n for n in x["nodes"] if n["id"] == x["root"])["name"] == name


def test_unsanctioned_people_are_not_named(g):
    sail(511000004, 4, "S4")
    assert "A Captain" not in json.dumps(links.graph(511000004, 3)) and links.entity("capt") is None and links.entity("boss")
