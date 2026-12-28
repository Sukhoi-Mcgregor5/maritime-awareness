"""Port calls, loading state, cargo, fuel and crew estimates, route checks."""

from fastapi import APIRouter, Depends, HTTPException, Query

from api.auth import current
from api.reply import Route
from detection import voyage

router = APIRouter(route_class=Route, prefix="/voyage", tags=["voyage"], dependencies=[Depends(current)])


@router.get("/arrivals")
def arrivals(port: str = Query(min_length=2, max_length=60)):
    """Ships heading for a port, when they should arrive and whether weather may delay them."""
    r = voyage.arrivals(port)
    if not r["port"]: raise HTTPException(404, "No port of that name is known")
    return r


@router.get("/{mmsi}")
def ship(mmsi: int):
    """Port calls, estimates and destination of one ship. Every fact carries its basis."""
    if voyage.find(mmsi) is None: raise HTTPException(404, "Vessel not known")
    return voyage.summary(mmsi)


def jobs() -> list:
    """Coroutines started with the app."""
    return [voyage.run()]
