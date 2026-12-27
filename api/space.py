"""Satellite checks: is a ship where it says, and is anything there that says nothing?"""

from fastapi import APIRouter, Depends

from api.auth import current

router = APIRouter(tags=["space"], dependencies=[Depends(current)])


def jobs() -> list:
    """Coroutines started with the app."""
    return []
