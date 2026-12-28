"""Create an admin, or reset any user's password. Reads the password from stdin: python -m tools.set_password NAME"""

import sys
import time

from api.auth import hash_password
from database import db

name, pw = sys.argv[1].strip().lower(), sys.stdin.readline().strip()
if len(pw) < 12: sys.exit("Use at least 12 characters")
if db.read("SELECT 1 FROM users WHERE name=?", (name,)): db.write("UPDATE users SET hash=? WHERE name=?", (hash_password(pw), name)); db.write("DELETE FROM sessions WHERE user=?", (name,))
else: db.write("INSERT INTO users VALUES(?,'admin',?,?)", (name, hash_password(pw), int(time.time())))
print(f"password set for {name}")
