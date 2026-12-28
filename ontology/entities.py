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
