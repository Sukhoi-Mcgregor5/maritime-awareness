"""Who owns, manages and meets whom."""


def graph(mmsi: int, depth: int = 2) -> dict:
    """{"nodes": [{id, kind: vessel|company|person|other, name, country, topics: [str], url, mmsi, imo, risk}], "edges": [{a, b, kind: owner|manager|operator|meeting|identity|other, role, source, start, end}], "truncated": bool}"""
    return {"nodes": [], "edges": [], "truncated": False}


def exposure(imo: int) -> dict | None:
    """{"points": int, "reason": str, "path": [names]} when an unlisted ship is tied to a sanctioned party."""
    return None
