"""Weighs every source about a ship into one explained assessment."""

from fastapi import APIRouter, Depends

from api.auth import current

router = APIRouter(tags=["assess"], dependencies=[Depends(current)])


def jobs() -> list:
    """Coroutines started with the app."""
    return []
