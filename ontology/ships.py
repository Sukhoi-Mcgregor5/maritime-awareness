"""Ship classes and naval architecture: what a hull of a given size can carry, burn and need as crew.

AIS gives length, beam, draught and only "cargo" or "tanker". Everything here is an estimate with bounds.

Sources
[A] PIANC/IAPH, Approach Channels: A Guide for Design (1997), typical ship dimensions; and
[B] PIANC MarCom WG33, Guidelines for the Design of Fender Systems (2002), Appendix C, 50% confidence.
    Both as reproduced in NILIM Technical Note 309 (Japan, 2006), tables A.3 and A.6.
[C] IMO, Fourth IMO GHG Study 2020: table 35 (main engine power, design speed), table 17 (auxiliaries and boilers), equation 8
    (admiralty formula with draught exponent 0.66 and speed exponent 3), table 44 (weather and fouling), table 19 (fuel per kWh), CO2 factors.
[D] MARPOL Annex I, regulation 18: a tanker in ballast must float at least at 2.0 + 0.02 L metres amidships."""

import re

RHO = 1.025                     # sea water, t/m3
CO2 = {"oil": 3.114, "lng": 2.750}      # t CO2 per t fuel [C]

# Class table -> rows of (deadweight t, displacement t, length overall, length between perpendiculars, beam, laden draught).
HULLS = {
    "tanker": [(1000, 1450, 59, 54, 9.7, 3.8), (2000, 2810, 73, 68, 12.1, 4.7), (3000, 4140, 83, 77, 13.7, 5.3), (5000, 6740, 97, 91, 16, 6.1), (7000, 9300, 108, 102, 17.8, 6.7), (10000, 13100, 121, 114, 19.9, 7.5),
               (15000, 19200, 138, 130, 22.5, 8.4), (20000, 25300, 151, 143, 24.6, 9.1), (30000, 37300, 171, 163, 27.9, 10.3), (50000, 60800, 201, 192, 32.3, 11.9), (70000, 83900, 224, 214, 36.3, 13.2),
               (100000, 118000, 250, 240, 40.6, 14.6), (150000, 174000, 284, 273, 46, 16.4), (200000, 229000, 311, 300, 50.3, 17.9), (300000, 337000, 354, 342, 57, 20.1)],                     # [B]
    "bulk": [(5000, 6740, 106, 98, 15, 6.1), (7000, 9270, 116, 108, 16.6, 6.7), (10000, 13000, 129, 120, 18.5, 7.5), (15000, 19100, 145, 135, 21, 8.4), (20000, 25000, 157, 148, 23, 9.2), (30000, 36700, 176, 167, 26.1, 10.3),
             (50000, 59600, 204, 194, 32.3, 12), (70000, 81900, 224, 215, 32.3, 13.3), (100000, 115000, 248, 239, 37.9, 14.8), (150000, 168000, 279, 270, 43, 16.7), (200000, 221000, 303, 294, 47, 18.2), (250000, 273000, 322, 314, 50.4, 19.4)],   # [B]
    # The last row is one real ship, Ever Given (published particulars): the tables stop at 60,000 t.
    "container": [(7000, 10200, 116, 108, 19.6, 6.9), (10000, 14300, 134, 125, 21.6, 7.7), (15000, 21100, 157, 147, 24.1, 8.7), (20000, 27800, 176, 165, 26.1, 9.5), (25000, 34300, 192, 180, 27.7, 10.2), (30000, 40800, 206, 194, 29.1, 10.7),
                  (40000, 53700, 231, 218, 32.3, 11.7), (50000, 66500, 252, 238, 32.3, 12.5), (60000, 79100, 271, 256, 35.2, 13.2), (199629, 265876, 400, 382, 58.8, 16)],                     # [B]
    "general": [(1000, 1580, 63, 58, 10.3, 3.6), (2000, 3040, 78, 72, 12.4, 4.5), (3000, 4460, 88, 82, 13.9, 5.1), (5000, 7210, 104, 96, 16, 6.1), (7000, 9900, 115, 107, 17.6, 6.8), (10000, 13900, 128, 120, 19.5, 7.6),
                (15000, 20300, 146, 136, 21.8, 8.7), (20000, 26600, 159, 149, 23.6, 9.6), (30000, 39000, 181, 170, 26.4, 10.9), (40000, 51100, 197, 186, 28.6, 12)],                              # [B]
    "gas": [(1000, 2210, 68, 63, 11.1, 4.3), (2000, 4080, 84, 78, 13.7, 5.2), (3000, 5830, 95, 89, 15.4, 5.8), (5000, 9100, 112, 104, 17.9, 6.7), (7000, 12300, 124, 116, 19.8, 7.4), (10000, 16900, 138, 130, 22, 8.2),
            (15000, 24100, 157, 147, 24.8, 9.3), (20000, 31100, 171, 161, 27.1, 10), (30000, 44400, 194, 183, 30.5, 11.7), (50000, 69700, 227, 216, 35.5, 11.7), (70000, 94000, 252, 240, 39.3, 11.7), (100000, 128000, 282, 268, 43.7, 11.7)],  # [B]
    "vehicle": [(15000, 28500, 190, 175, 32.2, 9), (20000, 35500, 198, 182, 32.2, 10), (25000, 42000, 205, 189, 32.2, 10.9), (30000, 48000, 210, 193, 32.2, 11.7)],                             # [A]
}

# [C] table 35: (up to deadweight, main engine kW, design speed kn); table 17: electrical kW at sea, boiler kW at sea.
ENGINES = {
    "tanker": [(5000, 966, 11.4, 250, 0), (10000, 2761, 12.1, 375, 0), (20000, 4417, 12.9, 490, 0), (60000, 8975, 14.6, 510, 270), (80000, 11837, 14.8, 560, 280), (120000, 13319, 14.8, 690, 280), (200000, 17446, 15.1, 860, 300), (1e9, 27159, 15.5, 860, 300)],
    "bulk": [(10000, 1796, 11.8, 190, 0), (35000, 5941, 13.8, 190, 0), (60000, 8177, 14.3, 260, 0), (100000, 9748, 14.4, 410, 0), (200000, 16741, 14.5, 410, 0), (1e9, 20094, 14.6, 410, 0)],
    "container": [(13000, 5077, 16, 410, 0), (27000, 12083, 19, 900, 0), (43000, 20630, 21.1, 920, 0), (63000, 34559, 23.1, 1400, 0), (92000, 52566, 24.6, 1450, 0), (130000, 57901, 23.9, 1800, 0), (165000, 61231, 23.8, 2050, 0), (188000, 60202, 20.2, 2300, 0), (1e9, 60210, 20.3, 2300, 0)],
    "general": [(5000, 1454, 11.1, 60, 0), (10000, 3150, 12.7, 180, 0), (20000, 5280, 14, 520, 0), (1e9, 9189, 15, 520, 0)],
    "vehicle": [(9000, 7264, 17.3, 500, 0), (17000, 11831, 19.4, 550, 0), (1e9, 14588, 19.9, 550, 0)],
    "gas": [(30000, 2236, 14.2, 240, 100), (65000, 12832, 16.4, 1700, 100), (103000, 30996, 19, 2650, 150), (1e9, 36735, 19.2, 6750, 300)],
}

SIZES = {"tanker": [(10000, "small tanker"), (25000, "intermediate tanker"), (42000, "handysize tanker"), (60000, "medium range (MR) tanker"), (80000, "Panamax (LR1) tanker"), (122000, "Aframax (LR2) tanker"), (200000, "Suezmax tanker"), (320000, "very large crude carrier (VLCC)"), (1e9, "ultra large crude carrier")],
         "bulk": [(10000, "small bulk carrier"), (42000, "handysize bulk carrier"), (66000, "supramax bulk carrier"), (90000, "Panamax bulk carrier"), (125000, "post-Panamax bulk carrier"), (235000, "Capesize bulk carrier"), (1e9, "very large ore carrier")],
         "container": [(13000, "small feeder container ship"), (40000, "feeder container ship"), (68000, "Panamax container ship"), (120000, "post-Panamax container ship"), (165000, "very large container ship"), (1e9, "ultra large container ship")],
         "general": [(6000, "coaster"), (1e9, "general cargo ship")], "gas": [(30000, "small gas carrier"), (65000, "large gas carrier (LPG)"), (103000, "LNG carrier"), (1e9, "Q-Flex or Q-Max LNG carrier")], "vehicle": [(1e9, "vehicle carrier")]}
KIND = {"tanker": "Oil, product or chemical tanker", "bulk": "Bulk carrier", "container": "Container ship", "general": "General cargo ship", "gas": "Gas carrier", "vehicle": "Vehicle carrier"}

# Words in ship and fleet names that go with one trade. Weak evidence: used to rank, never to decide alone.
WORDS = {"gas": "LNG LPG GAS GAZ METHANE ETHANE ETHYLENE PROPANE BUTANE", "container": "MAERSK MSC CMA EVER ONE HMM ZIM OOCL SITC KMTC KOTA YM EXPRESS X-PRESS XPRESS SEALAND APL HYUNDAI WAN CONTAINER TEU SEASPAN COSCO",
         "vehicle": "HIGHWAY GLOVIS LEADER AUTO RORO CAR HOEGH MORNING ANJI", "bulk": "BULK BULKER ORE IRON NAVIOS CAPE", "tanker": "CHEM CHEMICAL OIL PETRO TANKER CRUDE STOLT ODFJELL BUNKER"}
WORDS = {w: k for k, ws in WORDS.items() for w in ws.split()}


# The PIANC tables describe the fleet of the 1990s. Standard ships built since carry more on the same length and beam (an ultramax bulk carrier
# of 200 x 32 m: 63,000 t, not 48,000). (length x beam, factor on deadweight), fitted to the published deadweight of 170 ships in our own traffic
# (Maritime Optima's public ship pages, read 28 December 2026) and tested on others.
MODERN = {"tanker": [(5500, 1), (5850, 1.2), (6300, 1.12), (8000, 1.1), (10100, 1.05), (20000, 1.05)], "bulk": [(5500, 1), (5900, 1.15), (6080, 1.22), (6400, 1.3), (7200, 1.1), (7350, 1.14), (9500, 1), (13000, 1.03), (15000, .97), (21000, 1)],
          "general": [(900, 1.4), (1500, 1.35), (2200, 1.25), (2900, 1.05), (5400, .85)], "gas": [(900, 1), (1600, 1.25), (6800, 1.25), (10500, 1)], "container": [(6000, 1), (6800, 1.1), (8500, 1), (14000, 1.1), (19700, 1.15), (23000, .97)]}


def between(rows, x, key):
    """Rows either side of x (by key) and how far along x lies; the ends hold."""
    if x <= key(rows[0]): return rows[0], rows[0], 0.0
    for a, b in zip(rows, rows[1:]):
        if x <= key(b): return a, b, (x - key(a)) / (key(b) - key(a))
    return rows[-1], rows[-1], 0.0


def hull(kind, length, beam, seen=0.0) -> dict:
    """Laden draught, displacement and deadweight for a hull, each (low, mid, high). `seen` is the deepest draught it has reported.

    The class table gives draught, fullness and the deadweight share for ships of the same deck area; the ship's own length and beam do the rest."""
    a, b, t = between(HULLS[kind], length * beam, lambda r: r[2] * r[4])
    mix = lambda f: f(a) + (f(b) - f(a)) * t
    T, cb = mix(lambda r: r[5]), mix(lambda r: r[1] / (RHO * r[3] * r[4] * r[5]))
    share, lpp = mix(lambda r: r[0] / r[1]), length * mix(lambda r: r[3] / r[2])
    if kind == "gas" and length >= 265: share *= .86        # LNG is light: Huashan (295 x 45 m) 91,753 t and Toho Emerald (290 x 45.8 m) 89,667 t, against a table that mixes in LPG ships
    p, q, u = between(MODERN.get(kind, [(1, 1)]), length * beam, lambda r: r[0])
    f = p[1] + (q[1] - p[1]) * u                    # half of the difference is fullness (more in box-shaped coasters), up to the 0.9 of the fullest hulls, the rest draught
    cb, full = min(.9, cb * f ** (.7 if kind == "general" else .5)), cb * f
    T *= full / cb
    typical, T = T, min(max(seen, T), T * 1.22)     # when it has floated deeper than the class average, it can
    disp = RHO * lpp * beam * T * cb
    spread = .3 if kind == "general" else .22 if length * beam < 4000 else .15 if .85 < length * beam / (mix(lambda r: r[2] * r[4])) < 1.15 else .22     # beyond the table's largest or smallest ship
    room = lambda x: (x * (1 - spread), x, x * (1 + spread))
    return {"kind": kind, "lpp": lpp, "beam": beam, "cb": cb, "typical": typical, "draught": (min(T, typical * .93), T, max(T * 1.1, min(seen, typical * 1.6))), "displacement": room(disp), "deadweight": room(disp * share), "light": disp * (1 - share)}


def afloat(h, T) -> float:
    """Displacement at draught T. A hull is finer below its load line: Cb(T) = 1 - (1 - Cb) (Td/T)^(1/3), Riddlesworth's method as given in ship-design texts."""
    Td = h["draught"][1]
    cb = max(.35, 1 - (1 - h["cb"]) * (Td / max(T, .5)) ** (1 / 3))
    return RHO * h["lpp"] * h["beam"] * T * cb


# Share of laden draught up to which a ship sails empty, and from which it is full. Reported draughts of merchant ships fall into two
# clear humps, empty and full; these are the valleys between them, read off 5,600 ships in our own data (December 2026).
# For tankers over 215 m the empty hump lies 15 to 30% above the MARPOL minimum [D], as it should. Container ships have no valley: they are never simply empty or full.
BANDS = {"tanker": [(170, .82, .93), (215, .78, .9), (1e9, .68, .85)], "bulk": [(1e9, .66, .85)], "general": [(1e9, .8, .95)], "gas": [(265, .74, .9), (1e9, .88, .92)], "container": [(1e9, .7, .88)], "vehicle": [(1e9, .7, .88)]}


def empty(h, length) -> tuple:
    """Draught range (m) of the ship when empty. Tankers may not float higher than the MARPOL minimum [D]; the top is the edge of the empty hump in BANDS."""
    top = band(h["kind"], length)[0] * h["typical"]
    low = 2 + .02 * h["lpp"] if h["kind"] == "tanker" and length >= 120 else .45 * h["typical"]       # other ships: about where the hump begins in our data
    return min(low, .9 * top), top


# Words in names and destinations of offshore service ships, which often broadcast the "cargo" type.
WORK = {"WINDFARM": "a wind farm", "WIND FARM": "a wind farm", "OFFSHORE": "offshore work", "PLATFORM": "a platform", "OILFIELD": "an oil field", "RIG": "a rig"}
CREWBOATS = ("ESVAGT", "WINDEA", "ACTA ", "WIND OF ", "BOURBON", "SKANDI", "NORMAND", "HAVILA", "VOS ", "EDDA ")          # fleets of offshore service owners


def work_boat(name, dest, length) -> str:
    """Why a ship that calls itself cargo is probably an offshore service vessel, or ""."""
    if length > 170: return ""
    if fleet := next((f.strip() for f in CREWBOATS if f"{name or ''} ".upper().startswith(f)), ""): return f"names beginning with {fleet} belong to offshore service fleets"
    return next((f"its destination names {what}" for w, what in WORK.items() if re.search(rf"\b{w}S?\b", (dest or "").upper())), "")


def band(kind, length): return next(b[1:] for b in BANDS[kind] if length < b[0])


def load(h, length, T) -> dict:
    """{state: laden|part|ballast|light, share, cargo: (low, mid, high) t} at draught T. Cargo is what is left after the empty ship, fuel, water and stores."""
    Td, dwt = h["draught"][1], h["deadweight"][1]
    aboard = max(0, afloat(h, T) - h["light"])                     # everything the ship carries, water ballast included
    stores = (.02 * dwt, .04 * dwt, .07 * dwt)                     # fuel, water and stores: a few percent of deadweight, more on long voyages
    share, volume = T / Td, h["kind"] in ("container", "vehicle")   # ships that fill up before they are heavy, and so always carry some ballast
    empty, full = band(h["kind"], length)
    state = "laden" if share >= full else "part" if share > empty else "light" if volume else "ballast"
    if state == "ballast": return {"state": state, "share": share, "cargo": (0, 0, .12 * dwt)}
    water = .12 * dwt if volume and state == "laden" else 0 if state == "laden" else .22 * dwt
    err = .08 * afloat(h, T)                                       # hull form and light weight are both class averages
    low, mid, high = aboard - stores[2] - water - err, aboard - stores[1] - water / 3, aboard - stores[0] + err / 2
    cap = h["deadweight"][2]
    return {"state": state, "share": share, "cargo": tuple(max(0, min(cap, x)) for x in (low, mid, high))}


def engine(h): return next(r for r in ENGINES[h["kind"]] if h["deadweight"][1] <= r[0])


def burn(h, sog, T=None) -> tuple | None:
    """Fuel in tonnes a day (low, mid, high) at a speed through water, all machinery. IMO's own method and class-average engines [C]."""
    if not sog or sog < 3: return None
    dwt = h["deadweight"][1]
    _, kw, v, elec, boiler = engine(h)
    draught = min(1.1, max(.4, (T or h["draught"][1] * .85) / h["draught"][1])) ** .66

    def day(power, rough, sfc):
        load = min(1.0, power * draught * (sog / v) ** 3 / rough)
        main = kw * load * sfc * (.455 * load ** 2 - .71 * load + 1.28)        # more fuel per kWh away from 80% load
        return (main + elec * 195 + boiler * 340) * 24 / 1e6
    return day(.8, .95, 170), day(1, .867 * .917 if dwt > 10000 else .909 * .917, 180), day(1.2, .78, 200)


def crew(kind, dwt) -> tuple:
    """(low, high, why). Officers and ratings; passengers, riding squads and guards are extra."""
    # Survey anchors: mean tanker crew 12 on the smallest to 25 on the largest (Seafarers International Research Centre, 2003 crew lists);
    # 13 on small modern bulk carriers to 28 on old large tankers (US Maritime Administration, 2000); 25 on Ever Given (2021). Coaster figures are judgement.
    if kind in ("tanker", "gas"): r = (8, 14) if dwt < 5000 else (13, 22) if dwt < 20000 else (19, 27)
    elif kind == "container": r = (11, 19) if dwt < 13000 else (17, 27)
    else: r = (6, 11) if dwt < 6000 else (11, 19) if dwt < 15000 else (17, 25)
    return *r, "Typical for this type and size. Based on published crew surveys, not on this ship's own list"


def kinds(type_, length, beam, draught, sog=0.0, name="") -> list[tuple[str, float, list[str]]]:
    """Which kind of ship this could be: [(class, 0-1, reasons)], likeliest first. AIS itself says only cargo or tanker."""
    if type_ not in (1, 2) or length < 40 or beam < 5: return []
    ratio, why = length / beam, {k: [] for k in HULLS}
    pts = {"tanker": 3.0, "gas": .6} if type_ == 2 else {"bulk": 1.0, "container": 1.0, "general": 1.0, "vehicle": .15}

    def tip(k, f, reason):
        if k in pts: pts[k] *= f; why[k].append(reason)
    if type_ == 2:
        if length >= 265 and ratio >= 6.1 and beam < 56:
            if draught <= 13: tip("gas", 40, "Too slender for an oil tanker of this length, and LNG carriers draw under 13 m")
        elif length >= 265: tip("gas", .1, "")
        if draught > 13: tip("gas", .02, "")
    else:
        if length < 110: tip("general", 4, "Most cargo ships under 110 m are general cargo coasters"); tip("container", .15, ""); tip("bulk", .5, "")
        elif length < 160: tip("general", 1.6, "Common size for general cargo ships"); tip("bulk", .8, "")
        else: tip("general", .3, "")
        if length > 335 and beam < 62 and draught < 17.6: tip("container", 25, "Only container ships and a few ore carriers are this long")
        elif ratio > 7.5 and length > 230: tip("container", 12, "Long and narrow for a bulk carrier")
        elif length > 160 and 5.7 < ratio < 7.2 and abs(beam - 32) < 1 and 176 <= length <= 230: tip("bulk", 2.5, "Length and beam match standard bulk carriers")
        elif 286 <= length <= 335 and 44 <= beam <= 58: tip("bulk", 4 if beam < 47 or beam > 49.5 else 1.5, "Length and beam match Capesize bulk carriers")
        if draught > 17.6: tip("bulk", 40, "Only ore and coal carriers float this deep")
        elif draught > 1.12 * hull("container", length, beam)["draught"][1]: tip("container", .15, ""); tip("bulk", 3, "Floats deeper than container ships of this size")
        if 170 <= length <= 232 and 27 <= beam <= 40: tip("vehicle", 2, "Size fits a vehicle carrier"); pts["vehicle"] *= 1 if draught <= 11 else .02
        else: pts["vehicle"] *= .1
        if sog >= 16: tip("container", 5, f"Making {sog:g} kn, faster than bulk carriers sail"); tip("vehicle", 4, f"Making {sog:g} kn"); pts["bulk"] *= .1; pts["general"] *= .4
    for w in name.upper().replace("-", " ").split():
        k = WORDS.get(w)
        if k in pts: tip(k, 8, f"The name contains {w}, usual for this trade")
    total = sum(pts.values())
    return sorted(((k, round(p / total, 2), [r for r in why[k] if r]) for k, p in pts.items() if p / total >= .04), key=lambda x: -x[1])


def size_name(kind, dwt) -> str:
    return next(n for top, n in SIZES[kind] if dwt <= top)


def idle(h) -> tuple:
    """Fuel in tonnes a day (low, mid, high) when stopped: generators and boilers only, table 17's sea load as a floor and twice that as a ceiling."""
    _, _, _, elec, boiler = engine(h)
    x = (elec * 195 + max(boiler, 70) * 340) * 24 / 1e6
    return .7 * x, x, 2 * x


def inland(type_, imo, length, beam, draught, flag) -> bool:
    """River barges carry AIS too, but sea-ship formulas do not fit them. No IMO number, a river state's flag and a hull that fits the locks."""
    return type_ in (1, 2) and not imo and flag in ("NL", "BE", "DE", "CH", "LU", "FR", "AT", "CZ", "PL", "RO", "HU", "SK", "RS", "BG") and 38 <= length <= 193 and beam <= 23 and draught <= 4.6


# What usually moves in each kind and size of ship: general trade knowledge, used to rank guesses.
TRADES = {"tanker": [(25000, ["refined products", "chemicals", "fuel oil or ship's bunkers", "vegetable oils"]), (60000, ["refined products (petrol, diesel, naphtha)", "chemicals or vegetable oils", "fuel oil"]),
                     (80000, ["refined products", "crude oil", "fuel oil"]), (122000, ["crude oil", "fuel oil", "refined products"]), (1e9, ["crude oil", "fuel oil"])],
          "gas": [(30000, ["LPG", "ammonia", "petrochemical gases"]), (65000, ["LPG", "ammonia"]), (1e9, ["LNG"])],
          "bulk": [(66000, ["grain", "coal", "steel, cement, fertiliser or other minor bulks"]), (125000, ["coal", "grain", "ores"]), (1e9, ["iron ore", "coal", "bauxite"])],
          "container": [(1e9, ["containers of mixed goods"])], "vehicle": [(1e9, ["cars, trucks and machinery"])],
          "general": [(6000, ["bulk goods such as grain, stone or fertiliser", "steel or timber", "project cargo"]), (1e9, ["steel or timber", "project cargo", "bagged or bulk goods"])]}
# Ports known mainly for one export. Only used when a ship loaded there.
EXPORTS = {**dict.fromkeys(("AUPHE", "AUDAM", "AUPWL", "BRTUB", "BRPMA", "ZASDB"), "iron ore"), **dict.fromkeys(("AUNTL", "AUHPT", "AUGLT", "ZARCB", "COPBO"), "coal"), **dict.fromkeys(("SARTA", "IQBSR", "RUPRI", "RUNVS", "RUKZP", "LYESS", "USCRP", "IRKHK"), "crude oil"),
           **dict.fromkeys(("QARLF", "USSAB", "AUDAR", "RUSAB"), "LNG"), **dict.fromkeys(("USMSY", "UAODS", "ARROS", "ARSLO"), "grain"), "GNKMR": "bauxite"}
