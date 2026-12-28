"""Builds data/terminals.json: ports with facilities and codes. Usage: python -m tools.build_terminals SOURCE_DIR

wpi.csv: NGA World Port Index, Pub. 150 (US government work, public domain).
locodes.csv, ports.csv: Wikidata (CC0): SELECT ?i ?code ?c {?i wdt:P1937 ?code; wdt:P625 ?c}, and the items among them that are ports.
cities1000.txt: GeoNames (CC BY 4.0), only to put a place name to a code.
The UNECE code list itself is not used: its terms do not clearly allow redistribution."""
import csv, json, re, sys
from collections import defaultdict
from math import cos, radians

from ontology.geo import DATA, nm, shore_nm

src = sys.argv[1]
FAC = {"Container": "c", "Solid Bulk": "b", "Liquid Bulk": "l", "Oil Terminal": "o", "LNG Terminal": "g", "Ro-Ro": "r", "Breakbulk": "k"}
SIZE = {"Very Small": 1, "Small": 2, "Medium": 3, "Large": 4}
ports = []
for r in csv.DictReader(open(src + "/wpi.csv", encoding="utf-8-sig")):
    fac = {v for k, v in FAC.items() if r[f"Facilities - {k}"] == "Yes"}
    if float(r["Oil Terminal Depth (m)"] or 0): fac.add("o")
    if float(r["Liquified Natural Gas Terminal Depth (m)"] or 0): fac.add("g")
    ports.append([r["Main Port Name"].strip(), round(float(r["Latitude"]), 3), round(float(r["Longitude"]), 3), r["UN/LOCODE"].replace(" ", ""),
                  SIZE.get(r["Harbor Size"], 1), "".join(sorted(fac)), r["Alternate Port Name"].strip()])
for i, p in enumerate(ports):      # the index repeats a few codes by mistake (St Petersburg, Florida has the Russian one): the larger port keeps it
    if p[3] and any(q[3] == p[3] and q is not p and (q[4], -j) > (p[4], -i) for j, q in enumerate(ports)): p[3] = ""
for name, lat, lon in json.loads((DATA / "ports.json").read_text()):
    if all(abs(p[1] - lat) > .2 or nm(lat, lon, p[1], p[2]) > 8 for p in ports): ports.append([name, lat, lon, "", 2, "", ""])

near = defaultdict(list)
for line in open(src + "/cities1000.txt", encoding="utf-8"):
    f = line.split("\t")
    near[int(float(f[4]) * 10), int(float(f[5]) * 10)].append((f[2], float(f[4]), float(f[5]), int(f[14])))


def spelled(code, name):
    it = iter(re.sub("[^A-Z]", "", name.upper()))
    return all(c in it for c in code)


def place(code, lat, lon):
    """The town a code stands for: close by, and its name contains the code's letters in order."""
    a, b, k = int(lat * 10), int(lon * 10), cos(radians(lat))
    c = [x for i in (-1, 0, 1) for j in (-1, 0, 1) for x in near.get((a + i, b + j), ()) if spelled(code[2:], x[0])]
    return min(c, key=lambda x: (x[1] - lat) ** 2 + ((x[2] - lon) * k) ** 2)[0] if c else ""


have, harbour, codes = {p[3] for p in ports}, {r["i"] for r in csv.DictReader(open(src + "/ports.csv"))}, {}
for r in csv.DictReader(open(src + "/locodes.csv")):
    m, c = re.match(r"Point\((\S+) (\S+)\)", r["c"]), r["code"]
    if not m or not re.fullmatch("[A-Z]{2}[A-Z2-9]{3}", c) or c in have: continue
    lon, lat, port = float(m[1]), float(m[2]), r["i"] in harbour
    if c in codes and not (port and not codes[c][3]) or abs(lat) > 85: continue
    seaside = shore_nm(lat, lon) > 0 or any(shore_nm(lat + i, lon + j) > 0 for i in (-.1, 0, .1) for j in (-.1, 0, .1))
    if port or seaside or c[:2] in ("NL", "BE"): codes[c] = (round(lat, 2), round(lon, 2), place(c, lat, lon), port)
lines = "\n".join(f"{c}{a},{b},{n}" for c, (a, b, n, _) in sorted(codes.items()))
(DATA / "terminals.json").write_text(json.dumps({"ports": ports, "codes": lines}, separators=(",", ":"), ensure_ascii=False))
print(len(ports), "ports", len(codes), "further codes,", sum(1 for c in codes.values() if c[2]), "named")
