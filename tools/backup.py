"""Copy the live database safely and keep the newest three copies."""

import sqlite3
import time
from pathlib import Path

from config import settings

src = Path(settings.db_path)
out = src.parent / "backup"
out.mkdir(exist_ok=True)
tmp, dst = out / "partial", out / time.strftime("%Y-%m-%d.db")
tmp.unlink(missing_ok=True)
a, b = sqlite3.connect(src), sqlite3.connect(tmp)
a.backup(b, pages=2000, sleep=0.02)
if b.execute("PRAGMA quick_check").fetchone()[0] != "ok": raise SystemExit("backup failed its integrity check")
a.close(); b.close()
tmp.replace(dst)
for p in sorted(out.glob("*.db"))[:-3]: p.unlink()
print(f"{dst} {dst.stat().st_size >> 20} MB")
