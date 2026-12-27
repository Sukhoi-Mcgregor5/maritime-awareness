"""Port calls, loading state, cargo, fuel and crew estimates, route checks."""

from fastapi import APIRouter, Depends

from api.auth import current

router = APIRouter(tags=["voyage"], dependencies=[Depends(current)])


def jobs() -> list:
    """Coroutines started with the app."""
    return []
