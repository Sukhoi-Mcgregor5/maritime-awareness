"""SQLite storage: one writer, thread-local readers, WAL. Sized for a free-tier VM disk (~45 write IOPS)."""

import asyncio
import json
import os
import sqlite3
import threading
from pathlib import Path

from config import settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS vessels(mmsi INTEGER PRIMARY KEY, name, imo, callsign, type, length, beam, draught, dest, eta,
  klass, lat, lon, sog, cog, hdg, nav, ts, first_seen, static_ts);
CREATE INDEX IF NOT EXISTS vessels_imo ON vessels(imo) WHERE imo>0;
CREATE TABLE IF NOT EXISTS tracks(bucket INTEGER, mmsi INTEGER, data BLOB, PRIMARY KEY(bucket,mmsi)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, ts INTEGER, type TEXT, severity INTEGER, mmsi INTEGER, mmsi2 INTEGER,
  name TEXT, lat REAL, lon REAL, title TEXT, details TEXT, status TEXT DEFAULT 'open', assignee TEXT, disposition TEXT,
  ended INTEGER, updated INTEGER);
CREATE INDEX IF NOT EXISTS alerts_status ON alerts(status,ts);
CREATE INDEX IF NOT EXISTS alerts_mmsi ON alerts(mmsi,ts);
CREATE INDEX IF NOT EXISTS alerts_mmsi2 ON alerts(mmsi2) WHERE mmsi2 IS NOT NULL;
CREATE INDEX IF NOT EXISTS alerts_ts ON alerts(ts);
CREATE TABLE IF NOT EXISTS notes(id INTEGER PRIMARY KEY, alert_id INTEGER, mmsi INTEGER, ts INTEGER, user TEXT, body TEXT);
CREATE INDEX IF NOT EXISTS notes_mmsi ON notes(mmsi) WHERE mmsi IS NOT NULL;
CREATE INDEX IF NOT EXISTS notes_alert ON notes(alert_id) WHERE alert_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS identity(id INTEGER PRIMARY KEY, mmsi INTEGER, ts INTEGER, field TEXT, old TEXT, new TEXT);
CREATE INDEX IF NOT EXISTS identity_mmsi ON identity(mmsi);
CREATE TABLE IF NOT EXISTS listings(id TEXT PRIMARY KEY, name TEXT, imo INTEGER, mmsi INTEGER, risk TEXT, datasets TEXT, flag TEXT, url TEXT, aliases TEXT);
CREATE TABLE IF NOT EXISTS zones(id INTEGER PRIMARY KEY, name TEXT, ring TEXT, on_enter INTEGER, on_exit INTEGER, types TEXT,
  listed_only INTEGER, severity INTEGER, created_by TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS watch(mmsi INTEGER PRIMARY KEY, label TEXT, user TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS stats(ts INTEGER, key TEXT, n INTEGER, PRIMARY KEY(key,ts)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, role TEXT, hash TEXT, ts INTEGER);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user TEXT, expires INTEGER);
CREATE TABLE IF NOT EXISTS access(id INTEGER PRIMARY KEY, ts INTEGER, last INTEGER, user TEXT, event TEXT, ip TEXT, device TEXT, session TEXT);
CREATE INDEX IF NOT EXISTS access_user ON access(user,ip);
CREATE INDEX IF NOT EXISTS access_session ON access(session);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY, ts INTEGER, user TEXT, action TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
"""


class DB:
    def __init__(self, path: str):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("SQLITE_TMPDIR", str(Path(path).parent.resolve()))      # large sorts spill to the disk, not to a /tmp that may be memory
        self._lock, self._local = threading.Lock(), threading.local()
        self._w = self._connect(6000)
        self._w.execute("PRAGMA page_size=16384")
        self._w.execute("PRAGMA auto_vacuum=INCREMENTAL")
        self._w.execute("PRAGMA journal_mode=WAL")
        self._w.executescript(SCHEMA)
        self._w.commit()

    def _connect(self, cache=1500):
        """Readers are one per worker thread, so each gets a small page cache."""
        c = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA synchronous=NORMAL")
        c.execute(f"PRAGMA cache_size=-{cache}")
        return c

    def ensure(self, sql):
        """Create a feature's tables. Called at import, so every statement must be idempotent."""
        with self._lock: self._w.executescript(sql); self._w.commit()

    # -- synchronous
    def read(self, sql, args=()):
        c = getattr(self._local, "c", None)
        if c is None: c = self._local.c = self._connect()
        return [dict(r) for r in c.execute(sql, args)]

    def stream(self, sql, args=()):
        """Rows one at a time, for results too large to hold."""
        self.read("SELECT 1")
        yield from self._local.c.execute(sql, args)

    def write(self, sql, args=(), many=False):
        with self._lock:
            try:
                cur = (self._w.executemany if many else self._w.execute)(sql, args)
                self._w.commit()
                return cur.lastrowid if not many else cur.rowcount
            except Exception:
                self._w.rollback()
                raise

    def replace_all(self, delete, insert, rows):
        with self._lock:
            try:
                self._w.execute(delete); self._w.executemany(insert, rows); self._w.commit()
            except Exception:
                self._w.rollback()
                raise

    def get(self, k, default=None):
        r = self.read("SELECT v FROM kv WHERE k=?", (k,))
        return json.loads(r[0]["v"]) if r else default

    def set(self, k, v):
        self.write("INSERT OR REPLACE INTO kv VALUES(?,?)", (k, json.dumps(v)))

    # -- awaitable
    async def aread(self, *a): return await asyncio.to_thread(self.read, *a)
    async def awrite(self, *a, **k): return await asyncio.to_thread(self.write, *a, **k)


db = DB(settings.db_path)


def audit(user, action, detail=""):
    import time
    db.write("INSERT INTO audit(ts,user,action,detail) VALUES(?,?,?,?)", (int(time.time()), user, action, str(detail)[:500]))
