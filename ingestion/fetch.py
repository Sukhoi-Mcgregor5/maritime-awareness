"""Downloads with a ceiling on size and time: a broken or hostile service must not fill this machine's memory or hold a thread."""

import json
import time
import zlib

import httpx

PIECE = 1 << 18


class TooMuch(RuntimeError):
    """The answer was larger, slower or stranger than any real one. The text is fit to show."""


def pieces(r: httpx.Response, limit: int, seconds: float):
    """The body in pieces of at most 256 KB, unpacked a little at a time, so a small file that unpacks to gigabytes is noticed early."""
    enc, end, n = r.headers.get("content-encoding", "identity").lower(), time.monotonic() + seconds, 0
    if enc not in ("", "identity", "gzip", "deflate"): raise TooMuch(f"used an unknown encoding ({enc[:20]})")
    new = (lambda: zlib.decompressobj(47)) if enc in ("gzip", "deflate") else None        # 47: gzip or zlib, whichever it is
    d = new and new()
    for raw in r.iter_raw():                                   # as it arrives: asking for full pieces would wait out a trickle
        if time.monotonic() > end: raise TooMuch("took too long to send its answer")
        while raw:
            if not d: out, raw = raw, b""
            else:
                if d.eof: d = new()
                try: out = d.decompress(raw, PIECE)
                except zlib.error: raise TooMuch("sent something unreadable (damaged compression)") from None
                raw = d.unused_data if d.eof else d.unconsumed_tail
            n += len(out)
            if n > limit: raise TooMuch("sent too much data")
            yield out


class Answer:
    def __init__(self, r, content): self.status_code, self.headers, self.content = r.status_code, r.headers, content

    def json(self): return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code != 200: raise RuntimeError(f"answered {self.status_code}")


def get(url: str, client=httpx, limit=4 << 20, seconds=60.0, headers=None, **k) -> Answer:
    """One GET, read whole. Blocking: call from a thread."""
    with client.stream("GET", url, headers={"Accept-Encoding": "gzip"} | (headers or {}), **k) as r:
        return Answer(r, b"".join(pieces(r, limit, seconds)) if r.status_code == 200 else b"")
