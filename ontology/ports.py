"""Ports, their terminals and codes, and reading the free-text destination that crews type into AIS.

data/terminals.json comes from the NGA World Port Index (public domain), Wikidata codes (CC0) and GeoNames place names (CC BY 4.0);
see tools/build_terminals.py. What a port handles is only ever stated when the index says so: most entries are blank."""

import json
import re
from functools import lru_cache
from math import cos, radians

from ontology.geo import DATA, nm
from ontology.models import MID

FACILITY = {"c": "containers", "b": "dry bulk", "l": "liquid bulk", "o": "oil", "g": "LNG", "r": "ro-ro", "k": "general cargo"}
COUNTRIES = set(MID.values())

# Common English names for ports the index lists under a local or a harbour-basin name.
NAMES = {"SGKEP": "Singapore", "SGJUR": "Singapore (Jurong)", "EGPSD": "Port Said", "EGSUZ": "Suez", "RULED": "St Petersburg", "CNTXG": "Tianjin", "PACTB": "Cristobal", "NLEUR": "Rotterdam (Europoort)",
         "BEANR": "Antwerp", "MYJHB": "Johor / Pasir Gudang", "BEGNE": "Ghent", "NLVLI": "Vlissingen", "CNSGH": "Shanghai", "CNNBO": "Ningbo", "CNZOS": "Zhoushan", "AEDXB": "Dubai", "TWKHH": "Kaohsiung",
         "CNNSA": "Nansha (Guangzhou)", "CNSHG": "Shanghai", "GBLGP": "London Gateway", "PAROD": "Rodman", "MYMKZ": "Melaka", "BRPMA": "Ponta da Madeira", "EGALY": "Alexandria", "EETLL": "Tallinn", "EEMUG": "Muuga (Tallinn)",
         "FRDKK": "Dunkirk", "TWTPE": "Taipei", "TWKEL": "Keelung", "GRPIR": "Piraeus", "INNSA": "Nhava Sheva", "KRINC": "Incheon", "KRYOS": "Yeosu", "KRKAN": "Gwangyang", "KRPTK": "Pyeongtaek", "RUVYS": "Vysotsk", "AESHJ": "Sharjah", "KHKOS": "Sihanoukville",
         "FRLAV": "Lavera", "INBOM": "Mumbai", "DKAAR": "Aarhus", "DKAAL": "Aalborg", "SEGOT": "Gothenburg", "PTLIS": "Lisbon", "DZALG": "Algiers", "ESLCG": "A Coruna", "MAJFL": "Jorf Lasfar", "PAONX": "Colon", "TWTXG": "Taichung", "MAPTM": "Tanger Med", "MTMLA": "Valletta (Malta)", "IDTAN": "Tanjung Uban", "RUKDT": "Kronstadt", "TRHAY": "Istanbul (Haydarpasa)", "PTLEI": "Leixoes", "ITVDL": "Vado Ligure"}
RENAME = {"Europa Point": "Gibraltar", "Pulau Bukom": "Singapore (Pulau Bukom)", "Pulau Sambu": "Batam (Pulau Sambu)"}       # entries without a code

# Codes in daily use that the open sources lack, with approximate harbour positions.
EXTRA = {"SGSIN": ("Singapore", 1.26, 103.8), "CNYSA": ("Yangshan (Shanghai)", 30.62, 122.07), "CNCJK": ("Changjiangkou anchorage (Shanghai)", 31.0, 122.5), "MYPKG": ("Port Klang", 3.0, 101.36),
         "EGEDK": ("El Dekheila", 31.15, 29.81), "MYPGU": ("Pasir Gudang", 1.43, 103.9), "MYTBI": ("Tanjung Bin", 1.33, 103.54), "MYLGI": ("Linggi", 2.38, 101.95), "MYPEN": ("Penang", 5.42, 100.35),
         "MYPGG": ("Pengerang", 1.35, 104.15), "IDBTM": ("Batam", 1.16, 103.99), "CNSHA": ("Shanghai", 31.36, 121.6), "CNNGB": ("Ningbo", 29.93, 121.85), "CNZOS": ("Zhoushan", 30.0, 122.1), "CNTSN": ("Tianjin", 38.97, 117.8),
         "MTMAR": ("Marsaxlokk", 35.83, 14.54), "MTMLA": ("Valletta (Malta)", 35.9, 14.52), "TRIST": ("Istanbul", 41.0, 28.98), "NLBOT": ("Rotterdam (Botlek)", 51.88, 4.29), "AEFJR": ("Fujairah", 25.17, 56.37),
         "TWTXG": ("Taichung", 24.27, 120.51), "BRSSZ": ("Santos", -23.96, -46.3), "TRIZM": ("Izmir", 38.44, 27.14), "TRALI": ("Aliaga", 38.83, 26.93), "BDCGP": ("Chattogram", 22.27, 91.8), "MAPTM": ("Tanger Med", 35.89, -5.5),
         "VNHPH": ("Haiphong", 20.86, 106.7), "THLCH": ("Laem Chabang", 13.07, 100.88), "PABLB": ("Balboa", 8.95, -79.57), "AEKFK": ("Khor Fakkan", 25.36, 56.37), "ESCEU": ("Ceuta", 35.89, -5.31), "CNTAO": ("Qingdao", 36.07, 120.2),
         "CNXMN": ("Xiamen", 24.45, 118.07), "CNYNT": ("Yantai", 37.55, 121.4), "CNQZJ": ("Quanzhou", 24.88, 118.68), "CNFOC": ("Fuzhou", 25.98, 119.5), "TRDIL": ("Diliskelesi", 40.77, 29.53), "RUKOL": ("Kola Bay (Murmansk)", 69.05, 33.2),
         "CNHHA": ("Huanghua", 38.32, 117.87), "CNCFD": ("Caofeidian", 38.93, 118.5), "MMRGN": ("Yangon", 16.76, 96.17), "CNSZX": ("Shenzhen", 22.5, 113.87), "CNDGG": ("Dongguan", 22.9, 113.6), "CNNDS": ("Ningde", 26.65, 119.65),
         "CNDOY": ("Dongying", 38.1, 118.97), "ESCAS": ("Castellon", 39.96, .02), "FRLAV": ("Lavera", 43.39, 4.99), "FRPJE": ("Port-Jerome", 49.47, .54), "INPRT": ("Paradip", 20.27, 86.67), "ZAZBA": ("Ngqura", -33.8, 25.69), "BRPOU": ("Porto do Acu", -21.85, -41.0),
         "DKSKA": ("Skaw / Skagen", 57.75, 10.65)}

# Names, local spellings and shorthand -> code. The Singapore anchorage and pilot-ground codes were checked against where ships reporting them lie.
ALIAS = {k: c for c, ks in {
    "SGSIN": "SINGAPORE SPORE SINGAPOR SGP SIN SG SGPEBGA SGPEBGB SGPEBGC SGPWBGA SGPWBGB PEBGA PEBGB PEBGC PWBGA PWBGB AEPA AEPB AEPC AEPBA AEPBB AEPBC AEBA AEBB AEBC AEHA AEHB AEHC AEW AEWSG AESPA ASPP ASSPU ASPU ARP AWW AWPA AWPB SINGAPOREEOPL EOPL",
    "NLRTM": "ROTTERDAM RDAM RTM NLROT ROTTERDAMNL MAASVLAKTE PERNIS WAALHAVEN MAASHAVEN HARTELHAVEN EEMHAVEN CALANDKANAAL", "DKSKA": "SKAGEN SKAW SKAGENROADS SKAWROADS", "CNHHA": "HUANGHUA", "CNCFD": "CAOFEIDIAN CFD", "MMRGN": "YANGON RANGOON", "RUKOL": "KOLABAY", "CNSZX": "SHENZHEN SHEKOU YANTIAN CNSHK CNYTN", "CNDGG": "DONGGUAN", "CNNDS": "NINGDE", "CNDOY": "DONGYING", "CNNSA": "NANSHA", "INBOM": "MUMBAI BOMBAY", "INMAA": "CHENNAI MADRAS", "EETLL": "TALLINN", "INNSA": "NHAVASHEVA", "FRLAV": "LAVERA", "TRDIL": "DILISKELESI", "CNYNT": "YANTAI",
    "NLBOT": "BOTLEK BOTLEKHAVEN", "NLEUR": "EUROPOORT", "NLAMS": "AMSTERDAM ADAM", "NLVLI": "VLISSINGEN FLUSHING VLISS", "BEANR": "ANTWERP ANR ANRBELGIUM ANTWERPEN ANVERS DEURGANCKDOK KALLO KANAALDOK LEOPOLDDOK BEVRIJDINGSDOK", "BEGNE": "GHENT GENT GAND KLUIZENDOK",
    "BEZEE": "ZEEBRUGGE", "FRDKK": "DUNKIRK DUNKERQUE", "FRLEH": "LEHAVRE HAVRE", "FRURO": "ROUEN", "DEHAM": "HAMBURG", "DEBRV": "BREMERHAVEN", "RULED": "SAINTPETERSBURG STPETERSBURG SPB SPETERSBURG STPETERBURG SANKTPETERBURG RUSPB",
    "RUULU": "USTLUGA", "RUPRI": "PRIMORSK", "RUKGD": "KALININGRAD", "RUNVS": "NOVOROSSIYSK NOVOROSSIISK NOVO", "ROCND": "CONSTANTA CONSTANTZA", "TRIST": "ISTANBUL", "TRIZM": "IZMIR", "TRALI": "ALIAGA", "MTMLA": "MALTA VALLETTA", "MTMAR": "MARSAXLOKK MTMXL MXLOKK",
    "GIGIB": "GIBRALTAR GIB", "MAPTM": "TANGERMED TANGIERMED TANGER", "ESCEU": "CEUTA", "ESLPA": "LASPALMAS", "EGPSD": "PORTSAID PSD EGPSE PORTSAIDEAST", "EGSUZ": "SUEZ SUEZCANAL SUEZANCH EGSUC EGSZC", "EGALY": "ALEXANDRIA", "EGDAM": "DAMIETTA", "EGEDK": "DEKHEILA ELDEKHEILA",
    "PABLB": "BALBOA PANAMA PANAMACANAL PAPTY PAPCN PANAMACANALPACIFIC", "PACTB": "CRISTOBAL COLON PAONX", "USHOU": "HOUSTON HOUSTONTX GALVESTONHOUSTON", "USMSY": "NEWORLEANS NOLA", "USNYC": "NEWYORK", "AEFJR": "FUJAIRAH FUJ FUJAIRAHANCH", "AEKFK": "KHORFAKKAN AEKLF KFK", "AEJEA": "JEBELALI",
    "CNSHA": "SHANGHAI SHA", "CNCJK": "CJK CJKCN CJKCHINA CJKPS CHANGJIANGKOU CNCJKANCH", "CNNGB": "NINGBO CNNBG BEILUN CNBEI CNNPO", "CNZOS": "ZHOUSHAN CNZHS", "CNTSN": "TIANJIN XINGANG CNTXG CNTJN CNTAG", "CNTAO": "QINGDAO CNQDG CNQIN", "CNYSA": "YANGSHAN CNYSN", "CNXMN": "XIAMEN CNXAM", "CNFOC": "FUZHOU",
    "CNQZJ": "QUANZHOU", "HKHKG": "HONGKONG CNHKG HK", "TWKHH": "KAOHSIUNG", "TWTXG": "TAICHUNG", "KRPUS": "BUSAN PUSAN KRBUS", "MYPKG": "PORTKLANG PORTKELANG KLANG PKLANG PKL MYPKL WESTPORT NORTHPORTKLANG", "MYTPP": "TANJUNGPELEPAS TPP PTP TGPELEPAS TPELEPAS", "MYPGU": "PASIRGUDANG PGU",
    "MYPGG": "PENGERANG MYPEN2", "MYPEN": "PENANG", "MYTBI": "TANJUNGBIN TGBIN", "MYLGI": "LINGGI SUNGAILINGGI", "IDBTM": "BATAM KABIL BATUAMPAR IDBUR IDKAB", "BDCGP": "CHITTAGONG CHATTOGRAM", "VNHPH": "HAIPHONG", "THLCH": "LAEMCHABANG", "GBSOU": "SOUTHAMPTON GBSTN", "GBIMM": "IMMINGHAM", "GBLIV": "LIVERPOOL"}.items() for k in ks.split()}

COUNTRY = set("BRAZIL INDIA CHINA TURKEY TURKIYE ITALY EGYPT INDONESIA IND VIETNAM RUSSIA USA UK KOREA SPAIN FRANCE BELGIUM NETHERLANDS HOLLAND NL GERMANY POLAND NORWAY SWEDEN DENMARK FINLAND GREECE MOROCCO ALGERIA MALAYSIA JAPAN TAIWAN UAE OMAN IRAN IRAQ KUWAIT QATAR AUSTRALIA CANADA MEXICO IRELAND PORTUGAL ROMANIA UKRAINE LIBYA PANAMA TX TEXAS LA LOUISIANA".split())
ORDERS = re.compile(r"\b(FOR ?ORDERS?|TO ?ORDERS?|ORDERS?|OPEN ?SEAS?|AT SEA|OWNERS?|TBN|TBA|UNKNOWN|NIL|NONE|DRIFT(ING)?|AWAITING|STS|HIGH ?SEAS?|FISHING.*|SEA TRIALS?)\b")
# Words that qualify a port rather than name one.
NOISE = re.compile(r"\b(OPL|PILOT|PBG|PBGA|PS|P/?S|ANCH?\.?|ANCHORAGE|ANCHOR|ROADS?|INNER|OUTER|OFF|EX|PORT OF|SEA ?BUOY|BUNKERING?|BUNKERS?|TRANSIT|WESTBOUND|EASTBOUND|N/?B|S/?B|ETA|VTS)\b")
KEY = re.compile(r"[^A-Z0-9]")
key = lambda s: KEY.sub("", s.upper())


class Port(tuple):
    """(name, lat, lon, code, size 1-4, facility letters)"""
    name, lat, lon, code, size, fac = (property(lambda s, i=i: s[i]) for i in range(6))


@lru_cache(1)
def _load():
    d = json.loads((DATA / "terminals.json").read_text())
    ps = [Port((NAMES.get(c) or RENAME.get(n) or re.sub(r"^(Port|Porto|Puerto) (Of|De) |(?<=\w) Hang$", "", n), a, b, c, s, f)) for n, a, b, c, s, f, _ in d["ports"]]
    byname: dict[str, list] = {}
    for p, raw in zip(ps, d["ports"]):
        for n in {key(x) for x in [p.name, raw[0], raw[0].split(" - ")[0], *raw[6].split(";")]}:
            if len(n) > 3: byname.setdefault(n, []).append(p)
    for line in d["codes"].split("\n"):                    # towns with a code: name matches only, never picked over a port
        c, (a, b, n) = line[:5], line[5:].split(",", 2)
        if len(k := key(n)) > 4 and k not in byname: byname[k] = [Port((n, float(a), float(b), c, 1, ""))]
    grid: dict[tuple, list] = {}
    for p in ps: grid.setdefault((int(p.lat // 1), int(p.lon // 1)), []).append(p)
    return ps, {p.code: p for p in ps if p.code}, byname, grid, "\n" + d["codes"]


def by_code(code: str) -> Port | None:
    if code in EXTRA:
        n, a, b = EXTRA[code]
        q = _load()[1].get(code)
        return Port((n, a, b, code, q.size if q else 3, q.fac if q else ""))
    if q := _load()[1].get(code): return q
    text = _load()[4]
    if (i := text.find("\n" + code)) < 0: return None
    a, b, n = text[i + 6:text.find("\n", i + 1) if text.find("\n", i + 1) > 0 else None].split(",", 2)
    return Port((n or f"{code[:2]} {code[2:]}", float(a), float(b), code, 1, ""))


def near(lat, lon, limit=12.0) -> tuple[Port, float] | None:
    """The port a position belongs to: distance counts, and a large harbour reaches further than a small one."""
    span = int(limit / 60 / max(.2, cos(radians(lat)))) + 1
    grid, best = _load()[3], None
    for i in range(int(lat // 1) - 1, int(lat // 1) + 2):
        for j in range(int(lon // 1) - span, int(lon // 1) + span + 1):
            for p in grid.get((i, (j + 180) % 360 - 180), ()):
                d = nm(lat, lon, p.lat, p.lon)
                if d <= limit and (best is None or d - 1.5 * p.size < best[2]): best = (p, d, d - 1.5 * p.size)
    return best and (best[0], round(best[1], 1))


def _edit(a, b, most):
    """Edit distance with swapped neighbours counted once; most + 1 when larger."""
    if abs(len(a) - len(b)) > most: return most + 1
    two, one = None, list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        cur = [i]
        for j, y in enumerate(b, 1):
            c = min(one[j] + 1, cur[-1] + 1, one[j - 1] + (x != y))
            if two and j > 1 and x == b[j - 2] and a[i - 2] == y: c = min(c, two[j - 2] + 1)
            cur.append(c)
        if min(cur) > most: return most + 1
        two, one = one, cur
    return one[-1]


def _named(k, at):
    """(port, unique) for an exact name, preferring larger ports, then nearer ones."""
    if k in ALIAS: return by_code(ALIAS[k]), True
    c = _load()[2].get(k)
    if not c: return None
    best = min(c, key=lambda p: (-p.size * 400 + (nm(*at, p.lat, p.lon) if at else 0)))
    return best, len({(round(p.lat), round(p.lon)) for p in c}) == 1


def _code(s):
    """'NLRTM', 'NL RTM', 'NL-RTM', 'RTM.NL' or 'SGSIN PEBGA' -> code, and whether the whole text was the code."""
    k = key(s)
    if re.fullmatch(r"[A-Z]{3}[ .,/_-]+[A-Z]{2}", s) and k[3:] in COUNTRIES and by_code(k[3:] + k[:3]): return k[3:] + k[:3], True
    m = re.match(r"([A-Z]{2})[ _.,/-]?([A-Z]{3})(?![A-Z])", s)
    if m and m[1] in COUNTRIES: return m[1] + m[2], len(k) == 5
    return None


def _segment(s, at):
    """(port, confidence, note) for one leg of the text."""
    s = s.strip(" .,;:-_*'\"/")
    k = key(s)
    if len(k) < 2: return None
    if k in ALIAS: return by_code(ALIAS[k]), "high", ""
    c = _code(s)
    if c:
        code, whole = c
        port = by_code(ALIAS.get(code, code))
        hit = _named(k, at) if whole and " " not in s else None       # five-letter names such as MALTA or GHENT look like codes
        if port and not (hit and hit[1] and hit[0].size > port.size + 1): return port, "high", "" if whole else "Text after the port code was ignored"
        if not hit and not port and whole: return None, "low", f"Looks like a port code in {code[:2]}, but it is not in our port list"
    if k in COUNTRY: return None, "low", "Names a country, not a port"
    if h := _named(k, at): return h[0], "high" if h[1] else "medium", "" if h[1] else "Several ports share this name; the largest or nearest was taken"
    t = re.sub(r"\s+", " ", NOISE.sub(" ", s)).strip(" .,")
    words = [w for w in re.split(r"[ ,./()_-]+", t) if w]
    if len(words) > 1 and words[0] in COUNTRIES and (h := _named("".join(words[1:]), at)): return h[0], "high" if h[1] else "medium", ""
    for n in range(len(words), 0, -1):              # longest leading, then trailing, run of words that names a port
        for run, rest in ((words[:n], words[n:]), (words[-n:], words[:-n])):
            q = "".join(run)
            if len(q) < 4 or q in COUNTRY or not (h := _named(q, at)): continue
            sure = h[1] and (all(w in COUNTRY or w in COUNTRIES for w in rest) or run == words[:n] and h[0].size > 2)
            return h[0], "high" if sure else "medium", "" if sure else "Only part of the text names a port"
    q = "".join(words)
    if len(q) >= 6:
        most = 1 if len(q) < 12 else 2
        names = {n for n, c in _load()[2].items() if c[0].size > 1} | {a for a in ALIAS if len(a) > 5}
        close = [(d, n) for n in names if n[:2] == q[:2] and abs(len(n) - len(q)) <= most and (d := _edit(q, n, most)) <= most]
        if close:
            d, n = min(close, key=lambda x: (x[0], -_named(x[1], at)[0].size))
            return _named(n, at)[0], "low", f"Read as a misspelling of {n.title()}"
    return None


@lru_cache(4096)
def _parse(raw, at):
    s = re.sub(r"[\s_@]+", " ", raw.upper()).strip()
    out = {"raw": raw, "port": None, "kind": "unread", "confidence": "low", "origin": None, "note": "Not recognised as a port"}
    if not s: return out | {"kind": "none", "note": "No destination entered"}
    via = re.search(r"\bVIA\b(.*)", s)
    if via: s = s[:via.start()].strip()
    back = "<" in s and ">" not in s
    legs = [x for x in re.split(r"\s*(?:<+[-=]*>+|[-=]*>[->=]*|<+[-=]*|\bTO\b(?! ?ORDER)|→|=+)\s*", s) if key(x)]
    if len(legs) < 2:       # a dash or slash separates two ports only when both sides read as ports
        for sep in (r"\s*-+\s*", r"\s*/+\s*"):
            parts = [x for x in re.split(sep, s) if key(x)]
            if len(parts) == 2 and all((h := _segment(p, at)) and h[0] and h[1] == "high" for p in parts) and len(key(s)) > 5: legs = parts; break
    if back: legs = legs[::-1]
    if not legs: return out
    last = legs[-1]
    if len(legs) > 1 and (h := _segment(legs[0], at)) and h[0]: out["origin"] = h[0].name
    if ORDERS.search(last):
        rest = ORDERS.sub(" ", last).strip()
        h = _segment(rest, at) if len(key(rest)) > 3 else None
        if h and h[0]: return out | {"port": h[0], "kind": "orders", "confidence": "medium" if h[1] != "low" else "low", "note": "Waiting for orders near this port"}
        return out | {"kind": "orders", "note": "No port given: the text means open sea or waiting for orders"}
    h = _segment(last, at)
    if not h: return out
    if h[0] and h[1] != "high" and re.search(r"\b(STRAITS?|CHANNEL|GULF|SEA|CANAL)\b", last): return out | {"note": "Names a stretch of water, not a port"}
    if not h[0]: return out | {"note": h[2]}
    return out | {"port": h[0], "kind": "port", "confidence": h[1], "note": h[2]}


def parse(raw: str, lat=None, lon=None) -> dict:
    """Reads an AIS destination: {raw, port: Port | None, kind: port|orders|unread|none, confidence, origin, note}."""
    return _parse((raw or "")[:60], None if lat is None or lon is None else (round(lat / 5) * 5, round(lon / 5) * 5))
