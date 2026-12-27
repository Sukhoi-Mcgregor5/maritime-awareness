"""News and incidents near ships, and outgoing webhooks."""


def near(lat: float, lon: float, radius_nm: float = 150, days: int = 14) -> list[dict]:
    """[{id, ts, title, url, source, kind, lat, lon, place, distance_nm}] newest first."""
    return []


def about(name: str, imo: int | None = None) -> list[dict]:
    """News items naming a ship, same shape as near()."""
    return []
