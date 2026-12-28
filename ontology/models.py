"""Domain types: vessels, AIS code tables, flag states, chokepoints."""

from __future__ import annotations

TYPES = ["unknown", "cargo", "tanker", "passenger", "fishing", "tug", "military", "pleasure", "highspeed", "service", "other"]
TYPE_ID = {t: i for i, t in enumerate(TYPES)}

NAV = {0: "Under way using engine", 1: "At anchor", 2: "Not under command", 3: "Restricted manoeuvrability",
       4: "Constrained by draught", 5: "Moored", 6: "Aground", 7: "Engaged in fishing", 8: "Under way sailing",
       11: "Towing astern", 12: "Pushing ahead", 14: "AIS-SART active"}

ALERT_TYPES = {"listed": "Sanctioned vessel present", "dark": "AIS gap", "sts": "Possible ship-to-ship transfer", "loiter": "Loitering",
               "jump": "Position anomaly", "identity": "Identity change", "zone": "Zone activity",
               "cable": "Slow over cable corridor", "distress": "Distress beacon", "watch": "Watchlist movement",
               "unseen": "Ship on radar without AIS", "absent": "Not where it reports", "draught": "Cargo change at sea",
               "deviation": "Route deviation", "exposure": "Linked to a sanctioned party"}

# Areas analysed on the server: (south, west, north, east). Each group is one live stream of at most 100 square degrees.
CHOKEPOINTS = {
    "Strait of Hormuz": (25.4, 55.2, 27.2, 57.4), "Suez Canal": (29.5, 32.1, 31.6, 32.8),
    "Bab el-Mandeb": (12.2, 42.8, 13.6, 43.9), "Malacca Strait": (1.5, 99.5, 5.5, 103.2),
    "Singapore Strait": (1.0, 103.2, 1.5, 104.6), "Taiwan Strait": (22.8, 118.0, 26.0, 121.0),
    "Gibraltar": (35.7, -6.1, 36.3, -5.0), "Dover Strait": (50.6, 1.0, 51.4, 2.3),
    "Bosphorus": (40.9, 28.85, 41.35, 29.25), "Danish Straits": (54.4, 10.4, 56.2, 13.1),
    "Kerch Strait": (44.9, 36.2, 45.6, 36.9), "Panama Canal": (8.7, -80.1, 9.6, -79.3),
    "Cape of Good Hope": (-36.0, 17.0, -33.3, 20.5), "Irish Sea": (51.8, -6.4, 54.7, -3.0),
}
HOTSPOTS = {
    "North Cape": (70.6, 20.0, 73.0, 32.0), "Western Channel": (49.0, -4.0, 51.0, 1.0), "Southern North Sea": (51.4, 1.0, 53.5, 4.5),
    "West of Ireland": (50.8, -11.0, 55.4, -6.4), "Gotland Basin": (56.5, 17.5, 59.2, 21.0), "Laconian Gulf": (36.0, 22.2, 36.9, 23.3),
    "Hurd Bank, Malta": (35.5, 14.2, 36.4, 15.4), "Fujairah anchorage": (24.6, 56.2, 25.4, 57.4), "East of Johor": (1.5, 104.6, 2.6, 105.4),
    "Galveston lightering": (28.3, -95.3, 29.6, -93.8),
}
FINLAND = {"Gulf of Finland and Åland": (58.8, 19.0, 60.8, 30.3)}     # inside the Finnish government feed
AREAS = CHOKEPOINTS | HOTSPOTS | FINLAND
SOURCE_BOXES = {"Chokepoints": list(CHOKEPOINTS.values()), "Hotspots": list(HOTSPOTS.values()), "Finland": list(FINLAND.values())}

_MID = """201AL 202AD 203AT 204PT 205BE 206BY 207BG 208VA 209CY 210CY 211DE 212CY 213GE 214MD 215MT 216AM 218DE 219DK
220DK 224ES 225ES 226FR 227FR 228FR 229MT 230FI 231FO 232GB 233GB 234GB 235GB 236GI 237GR 238HR 239GR 240GR 241GR 242MA
243HU 244NL 245NL 246NL 247IT 248MT 249MT 250IE 251IS 252LI 253LU 254MC 255PT 256MT 257NO 258NO 259NO 261PL 262ME 263PT
264RO 265SE 266SE 267SK 268SM 269CH 270CZ 271TR 272UA 273RU 274MK 275LV 276EE 277LT 278SI 279RS 301AI 303US 304AG 305AG
306CW 307AW 308BS 309BS 310BM 311BS 312BZ 314BB 316CA 319KY 321CR 323CU 325DM 327DO 329GP 330GD 331GL 332GT 334HN 336HT
338US 339JM 341KN 343LC 345MX 347MQ 348MS 350NI 351PA 352PA 353PA 354PA 355PA 356PA 357PA 358PR 359SV 361PM 362TT 364TC
366US 367US 368US 369US 370PA 371PA 372PA 373PA 374PA 375VC 376VC 377VC 378VG 379VI 401AF 403SA 405BD 408BH 410BT 412CN
413CN 414CN 416TW 417LK 419IN 422IR 423AZ 425IQ 428IL 431JP 432JP 434TM 436KZ 437UZ 438JO 440KR 441KR 443PS 445KP 447KW
450LB 451KG 453MO 455MV 457MN 459NP 461OM 463PK 466QA 468SY 470AE 471AE 472TJ 473YE 475YE 477HK 478BA 501TF 503AU 506MM
508BN 510FM 511PW 512NZ 514KH 515KH 516CX 518CK 520FJ 523CC 525ID 529KI 531LA 533MY 536MP 538MH 540NC 542NU 544NR 546PF
548PH 550TL 553PG 555PN 557SB 559AS 561WS 563SG 564SG 565SG 566SG 567TH 570TO 572TV 574VN 576VU 577VU 578WF 601ZA 603AO
605DZ 607TF 608SH 609BI 610BJ 611BW 612CF 613CM 615CG 616KM 617CV 618TF 619CI 620KM 621DJ 622EG 624ET 625ER 626GA 627GH
629GM 630GW 631GQ 632GN 633BF 634KE 635TF 636LR 637LR 638SS 642LY 644LS 645MU 647MG 649ML 650MZ 654MR 655MW 656NE 657NG
659NA 660RE 661RW 662SD 663SN 664SC 665SH 666SO 667SL 668ST 669SZ 670TD 671TG 672TN 674TZ 675UG 676CD 677TZ 678ZM 679ZW
701AR 710BR 720BO 725CL 730CO 735EC 740FK 745GF 750GY 755PY 760PE 765SR 770UY 775VE"""
MID = {int(x[:3]): x[3:] for x in _MID.split()}


def flag_of(mmsi: int) -> str:
    """Flag state (ISO alpha-2) encoded in the first three MMSI digits, '' if none."""
    return MID.get(mmsi // 1_000_000, "")


def vessel_type(code: int | None) -> int:
    """AIS ship-type code (ITU-R M.1371 table 53) -> index in TYPES."""
    c = code or 0
    if 70 <= c <= 79: return 1
    if 80 <= c <= 89: return 2
    if 60 <= c <= 69: return 3
    if c == 30: return 4
    if c in (31, 32, 52): return 5
    if c in (35, 55): return 6
    if c in (36, 37): return 7
    if 40 <= c <= 49: return 8
    if c in (33, 34, 50, 51, 53, 54, 58): return 9
    return 0 if c == 0 else 10


def valid_imo(imo: int | None) -> bool:
    """IMO numbers carry a check digit."""
    if not imo or not 1_000_000 <= imo <= 9_999_999:
        return False
    d = [int(c) for c in str(imo)]
    return sum(a * b for a, b in zip(d, range(7, 1, -1))) % 10 == d[6]


class Vessel:
    """Current state of one MMSI. Times are Unix seconds. Slots keep ~50k of these small."""

    __slots__ = ("mmsi", "name", "imo", "callsign", "type", "length", "beam", "draught", "dest", "eta", "klass",
                 "lat", "lon", "sog", "cog", "hdg", "nav", "ts", "first_seen", "static_ts", "events", "grade", "listing", "risk", "src", "via", "rx",
                 # working state, not persisted
                 "n", "interval", "a_lat", "a_lon", "a_ts", "slow_ts", "stop", "seen", "lost", "jump", "buf", "pt", "zones", "dirty")

    PERSIST = ("mmsi", "name", "imo", "callsign", "type", "length", "beam", "draught", "dest", "eta", "klass",
               "lat", "lon", "sog", "cog", "hdg", "nav", "ts", "first_seen", "static_ts")

    def __init__(self, mmsi: int):
        self.mmsi = mmsi
        for k in ("name", "callsign", "dest", "eta"): setattr(self, k, "")
        for k in ("imo", "type", "length", "beam", "draught", "ts", "first_seen", "static_ts", "risk", "n", "a_ts", "slow_ts", "stop", "seen", "lost", "rx"): setattr(self, k, 0)
        self.klass = "A"
        for k in ("lat", "lon", "sog", "cog", "hdg", "nav", "events", "grade", "listing", "a_lat", "a_lon", "jump", "buf", "pt", "zones", "src", "via"): setattr(self, k, None)
        self.interval = 0.0
        self.dirty = False
