"""Who owns, manages and meets whom."""

from fastapi import APIRouter, Depends, HTTPException, Query

from api.auth import current
from api.reply import Route
from database import db
from detection import links
from fleet import fleet

router = APIRouter(route_class=Route, prefix="/links", tags=["links"], dependencies=[Depends(current)])


@router.get("/search")
def search(q: str = Query(max_length=80)): return links.search(q)


@router.get("/entity/{i}")
def entity(i: str):
    if not (r := links.entity(i[:200])): raise HTTPException(404, "No published record with that reference. It may have been removed from its source list.")
    return r


@router.get("/{mmsi}")
def network(mmsi: int, depth: int = Query(2, ge=1, le=3), lookup: bool = False):
    """`lookup` waits for Wikidata when nothing is cached; without it the answer is immediate and says "pending"."""
    v = fleet.v.get(mmsi)
    imo = v.imo if v else next((r["imo"] for r in db.read("SELECT imo FROM vessels WHERE mmsi=?", (mmsi,))), 0)
    facts, state = links.wiki(imo or 0, lookup)
    return links.graph(mmsi, depth) | {"exposure": links.exposure(imo), "facts": facts, "facts_state": state, "info": links.info()}


def jobs() -> list:
    """Coroutines started with the app."""
    return [links.run()]
