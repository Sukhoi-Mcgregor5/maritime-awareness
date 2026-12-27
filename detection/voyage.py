"""Port calls, loading state, cargo, fuel and crew estimates, route checks."""


def summary(mmsi: int) -> dict:
    """{"calls": [{port, lat, lon, arrived, left, draught_in, draught_out, action: loaded|unloaded|unknown, source}],
    "facts": [{key, label, value, low, high, unit, basis: reported|estimated|inferred|unknown, confidence: low|medium|high, why}],
    "destination": {raw, port, lat, lon, distance_nm, eta_reported, eta_estimated, note} | None}"""
    return {"calls": [], "facts": [], "destination": None}
