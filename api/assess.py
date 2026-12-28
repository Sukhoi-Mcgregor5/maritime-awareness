"""The assessment of one ship and the ranked board of ships of interest."""

import asyncio
import logging

from fastapi import APIRouter, Depends

from api.auth import current
from api.reply import Route
from detection import assess as logic

log = logging.getLogger("assess")
router = APIRouter(route_class=Route, prefix="/assess", tags=["assess"], dependencies=[Depends(current)])


@router.get("/board")
def board(): return logic.board()


@router.get("/{mmsi}")
def assess(mmsi: int): return logic.assess(mmsi)


async def rank():
    """Keep the board current. A pass re-assesses only ships whose facts changed."""
    stop = False
    await asyncio.sleep(20)
    try:
        while True:
            try:
                if n := await asyncio.to_thread(logic.refresh_board, .2, lambda: stop): log.info("board: %d ships assessed", n)
            except Exception: log.exception("board refresh failed")
            await asyncio.sleep(600)
    finally: stop = True


def jobs() -> list:
    """Coroutines started with the app."""
    return [rank()]
