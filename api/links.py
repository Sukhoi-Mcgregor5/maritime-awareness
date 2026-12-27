"""Who owns, manages and meets whom."""

from fastapi import APIRouter, Depends

from api.auth import current

router = APIRouter(tags=["links"], dependencies=[Depends(current)])


def jobs() -> list:
    """Coroutines started with the app."""
    return []
