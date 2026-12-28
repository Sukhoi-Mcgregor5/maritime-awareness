"""Answers are written and compressed in the endpoint's own thread. FastAPI does both on the event loop, where a large answer
would hold up live tracking and everybody else."""

import gzip
import inspect
import json
from contextvars import ContextVar
from functools import wraps

from fastapi import Response
from fastapi.encoders import jsonable_encoder
from fastapi.routing import APIRoute

packs: ContextVar[bool] = ContextVar("packs", default=False)        # whether this browser takes gzip, set by main.Edge


def squeeze(r: Response) -> Response:
    if packs.get() and len(getattr(r, "body", b"")) >= 800 and "content-encoding" not in r.headers:
        r.body = gzip.compress(r.body, 5)
        r.headers["Content-Length"], r.headers["Content-Encoding"], r.headers["Vary"] = str(len(r.body)), "gzip", "Accept-Encoding"
    return r


def finished(fn):
    @wraps(fn)
    def call(*a, **k):
        r = fn(*a, **k)
        if not isinstance(r, Response): r = Response(json.dumps(r, ensure_ascii=False, allow_nan=False, separators=(",", ":"), default=jsonable_encoder).encode(), media_type="application/json")
        return squeeze(r)
    return call


class Route(APIRoute):
    """For APIRouter(route_class=Route). Leaves alone coroutines and endpoints that set cookies on the response they are given."""

    def __init__(self, path, endpoint, **k):
        plain = not inspect.iscoroutinefunction(endpoint) and all(p.annotation is not Response for p in inspect.signature(endpoint).parameters.values())
        super().__init__(path, finished(endpoint) if plain else endpoint, **k)
