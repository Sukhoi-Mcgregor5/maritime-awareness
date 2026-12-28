"""Approximate place and network of an IP address, from offline DB-IP Lite files (CC BY 4.0) refreshed monthly."""

import gzip
import ipaddress
import logging
import time
from pathlib import Path

import httpx
import maxminddb

from config import settings
from ingestion import fetch

log = logging.getLogger("geoip")
DIR = Path(settings.db_path).parent / "geo"
_db: dict = {}
LARGEST = 400 << 20           # bytes; the city file unpacks to about 130 MB


def load():
    for k in ("city", "asn"):
        if (p := DIR / f"{k}.mmdb").exists():
            try: _db[k] = maxminddb.open_database(str(p), maxminddb.MODE_MMAP)
            except Exception as e: log.warning("%s unreadable: %s", p.name, e)


def refresh():
    """Blocking. Downloads this month's files, or last month's while the new ones are not out yet."""
    DIR.mkdir(parents=True, exist_ok=True)
    now = time.gmtime()
    months = [f"{now.tm_year}-{now.tm_mon:02d}", f"{now.tm_year - (now.tm_mon == 1)}-{(now.tm_mon - 2) % 12 + 1:02d}"]
    for k in ("city", "asn"):
        dst, stamp = DIR / f"{k}.mmdb", DIR / f"{k}.month"
        have = stamp.read_text() if stamp.exists() and dst.exists() else ""
        for m in months:
            if have == m: break
            gz, tmp = DIR / f"{k}.gz", DIR / f"{k}.new"
            try:
                with httpx.stream("GET", f"https://download.db-ip.com/free/dbip-{k}-lite-{m}.mmdb.gz", timeout=60) as r:
                    if r.status_code == 404: continue
                    r.raise_for_status()
                    with gz.open("wb") as f:
                        for c in fetch.pieces(r, LARGEST, 900): f.write(c)
                with gzip.open(gz) as a, tmp.open("wb") as b:
                    while c := a.read(1 << 18):
                        if b.tell() > LARGEST: raise fetch.TooMuch("sent too much data")
                        b.write(c)
                maxminddb.open_database(str(tmp), maxminddb.MODE_MMAP).get("1.1.1.1")       # readable before it replaces the old one
                tmp.replace(dst)
                stamp.write_text(m)
                log.info("%s database updated to %s", k, m)
                break
            finally:
                gz.unlink(missing_ok=True); tmp.unlink(missing_ok=True)
    load()


def lookup(ip: str) -> dict:
    out = {"place": "", "country": "", "network": ""}
    try: a = ipaddress.ip_address(ip)
    except ValueError: return out
    if not a.is_global: return out | {"place": "Local network"}
    try:
        if c := _db.get("city") and _db["city"].get(ip):
            en = lambda k: ((c.get(k) or {}).get("names") or {}).get("en", "")
            region = (((c.get("subdivisions") or [{}])[0]).get("names") or {}).get("en", "")
            city, land = en("city").split(" (")[0], en("country")
            parts = [city, "" if land in region or city in region else region, land]
            out["place"], out["country"] = ", ".join(p for i, p in enumerate(parts) if p and p not in parts[:i]), (c.get("country") or {}).get("iso_code", "")
        if n := _db.get("asn") and _db["asn"].get(ip): out["network"] = n.get("autonomous_system_organization", "")
    except Exception as e: log.warning("lookup failed: %s", e)
    return out
