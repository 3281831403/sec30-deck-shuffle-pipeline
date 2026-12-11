"""Intake for the 牌堆洗牌发牌 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (`card`, `deck`, `rarity`, `pip`, `cost`, `copies`).
``FACETS``
    The queryable families: (`deck`, `rarity`, `pipb`, `costb`, `valb`).
``normalize_record(raw, meter=None) -> dict``
    Strictly validated canonical record; raises :class:`Rejected` otherwise.
``normalize_request(raw, meter=None) -> dict``
    Strictly validated canonical probe; raises :class:`Rejected` otherwise.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into accepted items and refusals carrying a reason code.

Cost model
----------
Reading one field costs one ``ingest_ops`` unit and validation stops at the
first failing field, so a refused row pays only for the fields actually read;
an accepted record pays one extra closing unit (6 fields + 1).
"""

from __future__ import annotations

SCHEMA = ('card', 'deck', 'rarity', 'pip', 'cost', 'copies')
FACETS = ('deck', 'rarity', 'pipb', 'costb', 'valb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'card'

WORDS = ('starter', 'arena', 'vault', 'ember', 'tide', 'frost')
CODES = ('common', 'rare', 'epic', 'mythic')
RANGES = {
    'pip': (1, 14),
    'cost': (0, 9),
    'copies': (1, 8),
}
FACET_POOLS = {
    'deck': WORDS,
    'rarity': CODES,
    'pipb': ('pl', 'pm', 'ph', 'px'),
    'costb': ('c0', 'c1', 'c2', 'c3'),
    'valb': ('v0', 'v1', 'v2', 'v3'),
}


class Rejected(ValueError):
    """Raised when a raw 牌 (or probe) cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _read_field(raw, name, meter):
    """Pay one field unit and fail loudly when the field is absent."""
    bump(meter, "ingest_ops")
    if not isinstance(raw, dict) or name not in raw:
        raise Rejected("missing:" + name)
    return raw[name]


def _read_text(raw, name, allowed, meter):
    value = _read_field(raw, name, meter)
    if not isinstance(value, str):
        raise Rejected("bad-type:" + name)
    text = value.strip().lower()
    if allowed is not None and text not in allowed:
        raise Rejected("unknown-value:" + name)
    return text


def _read_int(raw, name, meter):
    value = _read_field(raw, name, meter)
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad-type:" + name)
    low, high = RANGES[name]
    if not low <= value <= high:
        raise Rejected("out-of-range:" + name)
    return value


def normalize_record(raw, meter=None):
    """Validate one raw record and return its canonical form."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")

    card_value = _read_field(raw, ID_FIELD, meter)
    if not isinstance(card_value, str):
        raise Rejected("bad-type:" + ID_FIELD)
    card = card_value.strip()
    if not card or len(card) > MAX_ID or any(ch.isspace() for ch in card):
        raise Rejected("bad-id:" + ID_FIELD)

    deck = _read_text(raw, 'deck', frozenset(WORDS), meter)
    rarity = _read_text(raw, 'rarity', frozenset(CODES), meter)
    pip = _read_int(raw, 'pip', meter)
    cost = _read_int(raw, 'cost', meter)
    copies = _read_int(raw, 'copies', meter)

    bump(meter, "ingest_ops")
    return {
        ID_FIELD: card,
        'deck': deck,
        'rarity': rarity,
        'pip': pip,
        'cost': cost,
        'copies': copies,
    }


def normalize_request(raw, meter=None):
    """Validate one raw probe and return its canonical form."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    rid_value = raw.get("rid")
    if not isinstance(rid_value, str):
        raise Rejected("bad-type:rid")
    rid = rid_value.strip()
    if not rid:
        raise Rejected("bad-id:rid")

    facet_value = raw.get("facet")
    if not isinstance(facet_value, str):
        raise Rejected("bad-type:facet")
    facet = facet_value.strip().lower()
    if facet not in FACETS:
        raise Rejected("unknown-value:facet")

    key_value = raw.get("key")
    if not isinstance(key_value, str):
        raise Rejected("bad-type:key")
    key = key_value.strip().lower()
    if key not in FACET_POOLS[facet]:
        raise Rejected("unknown-value:key")

    want = raw.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad-type:want")
    if not 1 <= want <= MAX_HEAD:
        raise Rejected("out-of-range:want")

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, splitting accepted ones from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, refusing malformed ones and duplicate rids."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            request = normalize_request(raw, meter)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        if request["rid"] in seen:
            rejected.append({"index": position, "reason": "duplicate-rid"})
            continue
        seen.add(request["rid"])
        accepted.append(request)
    return {"accepted": accepted, "rejected": rejected}
