"""News and incidents near ships, and outgoing webhooks."""

from fastapi import APIRouter, Depends

from api.auth import current

router = APIRouter(tags=["signals"], dependencies=[Depends(current)])


def jobs() -> list:
    """Coroutines started with the app."""
    return []
