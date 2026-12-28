"""Companies, people and organisations around a ship, and what their published roles mean."""

import re

KINDS = {"Vessel": "vessel", "Company": "company", "Organization": "company", "LegalEntity": "company", "Person": "person"}

# Publisher id -> (name, sanctioning authority or ""). Only lists with an authority make a party "sanctioned".
LISTS = {"us_ofac_sdn": ("US OFAC sanctions list", "United States"), "gb_fcdo_sanctions": ("UK sanctions list", "United Kingdom"),
         "eu_journal_sanctions": ("EU Official Journal", "European Union"), "ca_dfatd_sema_sanctions": ("Canada sanctions list", "Canada"),
         "un_1718_vessels": ("UN 1718 Committee vessel list", "United Nations"), "ua_war_sanctions": ("Ukraine war sanctions portal", "Ukraine"),
         "kp_rusi_reports": ("RUSI reports on North Korea", ""), "tokyo_mou_detention": ("Tokyo MOU detention list", ""),
         "black_sea_mou_detention": ("Black Sea MOU detention list", ""), "paris_mou_banned": ("Paris MOU banned ships", ""),
         "wikidata": ("Wikidata (CC0), community-edited", ""), "ais": ("Our own AIS analysis", "")}
INSPECTIONS = {"tokyo_mou_detention", "black_sea_mou_detention"}      # name the company on the day of an inspection
UNDATED = {"kp_rusi_reports"}                                         # research reports, some a decade old, without dates

_OWN = {"owner", "owners", "shipowner", "owned", "owns"}
_MANAGE = {"manager", "managers", "managed", "ism"}
_OPERATE = {"operator", "operated", "operates"}
_FILL = {"and", "or", "ship", "vessel", "registered", "beneficial", "technical", "commercial", "commerce", "security", "safety", "not", "further",
         "specified", "company", "controlled", "controls", "by"}
_FORMER = re.compile(r"\b(former|formerly|previous|previously|ex|past|prior|sold|scrapped|until)\b")
_LABEL = {"commerce manager": "Commercial manager", "security manager": "Safety manager (ISM)", "ism company": "Safety manager (ISM)",
          "company": "Company named at port inspection", "associated company": "Company named at port inspection", "captain": "Captain",
          "owner": "Owner", "related-to": "Related to",
          "registered vessel (operated or managed)": "Operator or manager", "operated or managed": "Operator or manager", "owned or controlled": "Owner or controller",
          "owned": "Owner", "owned or controlled by": "Owned or controlled by"}


def role(schema: str, text: str, source: str, to_ship: bool = True) -> tuple[str, str, bool]:
    """(kind, label, former). Only roles that plainly say who owns, manages or operates count; anything vaguer is "other"."""
    r = " ".join(text.split())
    low = r.lower()
    label = _LABEL.get(low) or (r[:1].upper() + r[1:])[:140]
    if schema == "Ownership" and not r: return "owner", "Owner or operator" if source == "gb_fcdo_sanctions" and to_ship else "Owner", False
    if not r: return "other", "Linked (role not stated)", False
    if schema == "Ownership" and low == "property in the interest of": return "owner", "Property in the interest of", False
    if source in INSPECTIONS: return ("manager" if "company" in low else "other"), label, False
    former = bool(_FORMER.search(low))
    words = set(re.findall(r"[a-z&-]+", low.replace("document of compliance holder", "ism"))) - _FILL - {"former", "formerly", "previous"}
    if schema not in ("Ownership", "UnknownLink") or not words or not words <= _OWN | _MANAGE | _OPERATE: return "other", label, former
    return ("owner" if words & _OWN else "manager" if words & _MANAGE else "operator"), label, former


def authorities(lists) -> str:
    """'the United States and the European Union' for a set of list ids."""
    names = [("the " if a[0] in "UE" and a != "Ukraine" else "") + a for d in LISTS if d in lists and (a := LISTS[d][1])]
    return " and ".join([", ".join(names[:-1]), names[-1]] if len(names) > 1 else names)


_PRIVATE = re.compile(r"\b(d\.?o\.?b\.?|born|birth|passport|national id|identity (?:card|number)|id (?:no|number|card)|tax (?:id|number)|address|resid\w+|home|phone|telephone|e-?mail)\b|\S@\S|\d{7,}", re.I)


def public_text(s: str, limit=600) -> str:
    """A published reason with any sentence carrying birth dates, documents, addresses or contacts left out."""
    s = " ".join(x for x in re.split(r"(?<=[.;])\s+", " ".join((s or "").split())) if not _PRIVATE.search(x))
    return s if len(s) <= limit else s[:limit].rsplit(" ", 1)[0] + " ..."


# Every list that names ships -> (name, who is behind it, whether that is a sanction). Order is the order in which they are quoted.
SHIP_LISTS = {"us_ofac_sdn": ("US OFAC sanctions list", "the United States", True), "un_1718_vessels": ("UN 1718 Committee (North Korea) vessel list", "the United Nations", True),
              "gb_fcdo_sanctions": ("UK sanctions list", "the United Kingdom", True), "eu_journal_sanctions": ("EU Official Journal", "the European Union", True), "eu_fsf": ("EU financial sanctions list", "the European Union", True),
              "eu_sanctions_map": ("EU sanctions map", "the European Union", True), "ca_dfatd_sema_sanctions": ("Canada sanctions list", "Canada", True), "ch_seco_sanctions": ("Switzerland SECO sanctions list", "Switzerland", True),
              "us_trade_csl": ("US Consolidated Screening List", "the United States", True), "fr_tresor_gels_avoir": ("France asset freeze register", "France", True), "mc_fund_freezes": ("Monaco asset freeze list", "Monaco", True),
              "be_fod_sanctions": ("Belgium financial sanctions list", "Belgium", True), "ae_local_terrorists": ("UAE local terrorist list", "the United Arab Emirates", True),
              "ua_war_sanctions": ("Ukraine war sanctions portal", "Ukraine", False), "us_cbp_forced_labor": ("US import ban for suspected forced labour", "US Customs and Border Protection", False),
              "tokyo_mou_detention": ("Tokyo MOU detention list", "", False), "black_sea_mou_detention": ("Black Sea MOU detention list", "", False), "abuja_mou_detention": ("Abuja MOU detention list", "", False), "paris_mou_banned": ("Paris MOU banned ships", "", False)}


def and_list(xs) -> str: return " and ".join([", ".join(xs[:-1]), xs[-1]] if len(xs) > 1 else xs)


def list_name(d) -> str: return SHIP_LISTS.get(d, (d.replace("_", " "),))[0]


def sanctioned_by(datasets) -> list[str]:
    """Authorities whose own sanctions name the ship, once each: several lists republish the same decision."""
    have = set(datasets)
    return list(dict.fromkeys(who for d, (_, who, real) in SHIP_LISTS.items() if real and d in have))


def ship_name(s) -> str:
    """The name alone: some lists write 'IMO 9333785 ("SEADAR")'."""
    m = re.fullmatch(r"""IMO\s*(?:number|no\.?)?\s*:?\s*\d{7}\W*(.*?)\W*""", (s or "").strip(), re.I)
    return m[1] if m and m[1] else (s or "").strip()


def merge_listings(rows) -> list[dict]:
    """One record per hull. Each authority publishes its own entry for the same ship, so keeping only one of them would call a ship
    that the UK, the EU and Canada sanction merely "shadow fleet". The parts stay in `records`, each with its own link."""
    rank, by, out = {d: i for i, d in enumerate(SHIP_LISTS)}, {}, []
    for r in rows: by.setdefault(("imo", r["imo"]) if r["imo"] else ("id", r["id"]), []).append(r)
    for g in by.values():
        parts = []
        for r in g:
            ds, tags = [d for d in (r["datasets"] or "").split(";") if d], [t for t in (r["risk"] or "").split(";") if t]
            if "sanction" in tags and ds and all(d in SHIP_LISTS and not SHIP_LISTS[d][2] for d in ds): tags = [t for t in tags if t != "sanction"] or ["reg.warn"]       # an import ban on a catch is not a sanction on the ship
            parts.append(r | {"risk": ";".join(tags), "datasets": ";".join(ds)})
        parts.sort(key=lambda r: ("sanction" not in r["risk"].split(";"), min((rank.get(d, 99) for d in r["datasets"].split(";")), default=99), r["id"]))
        join = lambda k: list(dict.fromkeys(x for r in parts for x in (r[k] or "").split(";") if x))
        for r in parts: r["name"] = ship_name(r["name"])
        names = list({x.casefold(): x for r in reversed(parts) for x in map(ship_name, reversed((r["name"], *(r.get("aliases") or "").split(";")))) if x}.values())[::-1]
        names = [parts[0]["name"], *(n for n in names if n.casefold() != (parts[0]["name"] or "").casefold())]
        numbers = list(dict.fromkeys(r["mmsi"] for r in parts if r["mmsi"]))
        out.append(parts[0] | {"risk": ";".join(join("risk")), "datasets": ";".join(sorted(join("datasets"), key=lambda d: rank.get(d, 99))), "aliases": ";".join(names[1:]), "mmsi": numbers[0] if numbers else 0, "numbers": numbers,
                               "flag": next((r["flag"] for r in parts if r["flag"]), ""), "records": [{k: r[k] for k in ("id", "name", "risk", "datasets", "url")} for r in parts]})
    return out


FIRM = ("imo", "mmsi+name")            # matches strong enough to say the record is about this ship
MATCH = {"imo": "IMO number", "mmsi+name": "MMSI and name", "imo?": "IMO number, but the ship sending it does not look like the listed one", "mmsi": "MMSI only, unconfirmed"}


def match_kind(v, r, other=None) -> str:
    """"imo", or "imo?" when the number is a listed ship's but the sender is plainly not that ship: small boats do type in somebody else's
    number. Needs a different name and MMSI, and a hull that is too small for an IMO number or unlike the listed ship itself (`other`), heard elsewhere."""
    names = lambda n: "".join(c for c in (n or "").upper() if c.isalnum())
    known = {names(n) for n in (r["name"], *(r.get("aliases") or "").split(";"))} - {""}
    ours = lambda x: names(x.name) in known or x.mmsi in (r.get("numbers") or [r["mmsi"]])
    if ours(v) or not v.length: return "imo"
    unlike = other is not None and other is not v and other.length and ours(other) and not .75 < v.length / other.length < 1.33
    return "imo?" if v.length < 30 or unlike else "imo"          # 30 m: the smallest listed merchant ships and trawlers are longer; judgement
