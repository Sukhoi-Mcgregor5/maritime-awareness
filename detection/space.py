"""Satellite checks: is a ship where it says, and is anything there that says nothing?"""


def evidence(mmsi: int, days: int = 14) -> list[dict]:
    """Stored checks, newest first: [{id, ts, sensor: radar|optical, scene, result: confirmed|absent|unclear|cloud, distance_m, length_m, lat, lon, note}]"""
    return []
