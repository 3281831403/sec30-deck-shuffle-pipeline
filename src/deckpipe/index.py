"""Counters per family and value, with a compact order-free encoding.

Contract
--------
``KINDS``
    The five families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps (the largest ``want``).
``Index.add(record, meter=None) -> None``
    Folds one record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact binary encoding of the whole stored state.

Cost model
----------
Folding a record costs one ``index_ops`` unit per family plus one unit for
every newly created cell.  An examination counts one ``index_reads`` unit.

Encoding
--------
The dump is header ``DKP1`` followed by a prefix table, a global sorted table
of every leading identifier and one fixed record per cell (family/value
positions, count, single-byte references into the identifier table).  Every
part is sorted, so identical logical states always produce identical bytes
regardless of ingestion order.
"""

from __future__ import annotations

import struct

from .ingest import FACETS, FACET_POOLS, ID_FIELD, MAX_HEAD, bump

KINDS = FACETS
TOP = MAX_HEAD
HEADER = b"DKP1"
WIDE_MARKER = 255

BANDS = {
    'pipb': ('pip', (5, 9, 12), ('pl', 'pm', 'ph', 'px')),
    'costb': ('cost', (3, 6, 8), ('c0', 'c1', 'c2', 'c3')),
}
CMP_EDGES = (10, 24, 44)
CMP_CODES = ('v0', 'v1', 'v2', 'v3')
CMP_KIND = 'valb'

_VALUE_INDEX = {
    kind: {value: pos for pos, value in enumerate(FACET_POOLS[kind])}
    for kind in KINDS
}


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        return _band(int(record['pip'] * record['copies']), CMP_EDGES, CMP_CODES)
    return record[kind]


def _split_identifier(card_id):
    """Split ``'cd00012'`` into ``('cd', 12, 5)``; bare prefixes get no number."""
    split = len(card_id)
    while split and card_id[split - 1].isdigit():
        split -= 1
    prefix, digits = card_id[:split], card_id[split:]
    if digits:
        return prefix, int(digits), len(digits)
    return card_id, None, 0


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        # (kind, value) -> [n, [sorted unique leading identifiers]]
        self._stats = {}

    def add(self, record, meter=None):
        card_id = record[ID_FIELD]
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                bump(meter, "index_ops")
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            top = cell[1]
            if card_id not in top:
                top.append(card_id)
                top.sort()
                if len(top) > TOP:
                    del top[TOP:]

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    # ------------------------------------------------------------------
    # Encoding
    # ------------------------------------------------------------------

    def _ordered_cells(self):
        order = []
        for kind in KINDS:
            for value in FACET_POOLS[kind]:
                cell = self._stats.get((kind, value))
                if cell is not None:
                    order.append((kind, value, cell))
        return order

    def dump(self, meter=None):
        """Compact, order-independent encoding of every counter."""
        order = self._ordered_cells()
        id_set = set()
        for _kind, _value, (_n, top) in order:
            id_set.update(top)
        id_table = sorted(id_set)
        id_pos = {card_id: pos for pos, card_id in enumerate(id_table)}

        prefixes = {}
        for card_id in id_table:
            prefix, _number, width = _split_identifier(card_id)
            if prefix not in prefixes:
                prefixes[prefix] = width
            elif prefixes[prefix] != width:
                prefixes[prefix] = 0
        prefix_table = sorted(prefixes)
        prefix_pos = {prefix: pos for pos, prefix in enumerate(prefix_table)}

        out = bytearray(HEADER)
        out += struct.pack(">H", len(prefix_table))
        for prefix in prefix_table:
            raw = prefix.encode("utf-8")
            out += struct.pack(">BB", len(raw), prefixes[prefix]) + raw

        out += struct.pack(">H", len(id_table))
        for card_id in id_table:
            prefix, number, _width = _split_identifier(card_id)
            if number is not None and prefixes[prefix] and number <= 0xFFFF:
                out += struct.pack(">BH", prefix_pos[prefix], number)
            else:
                raw = card_id.encode("utf-8")
                out += struct.pack(">BH", WIDE_MARKER, len(raw)) + raw

        out += struct.pack(">H", len(order))
        for kind, value, (n, top) in order:
            out += struct.pack(">BBHH", KINDS.index(kind),
                               _VALUE_INDEX[kind][value], n, len(top))
            for card_id in top:
                ref = id_pos[card_id]
                if ref < WIDE_MARKER:
                    out += struct.pack(">B", ref)
                else:
                    out += struct.pack(">BH", WIDE_MARKER, ref)
        return bytes(out)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        view = memoryview(data)
        pos = len(HEADER)

        prefix_count = struct.unpack_from(">H", view, pos)[0]
        pos += 2
        prefixes = []
        for _ in range(prefix_count):
            raw_len, width = struct.unpack_from(">BB", view, pos)
            pos += 2
            prefix = bytes(view[pos:pos + raw_len]).decode("utf-8")
            pos += raw_len
            prefixes.append((prefix, width))

        id_count = struct.unpack_from(">H", view, pos)[0]
        pos += 2
        id_table = []
        for _ in range(id_count):
            marker = view[pos]
            pos += 1
            if marker != WIDE_MARKER:
                number = struct.unpack_from(">H", view, pos)[0]
                pos += 2
                prefix, width = prefixes[marker]
                text = str(number).zfill(width) if width else str(number)
                id_table.append(prefix + text)
            else:
                raw_len = struct.unpack_from(">H", view, pos)[0]
                pos += 2
                id_table.append(bytes(view[pos:pos + raw_len]).decode("utf-8"))
                pos += raw_len

        instance = cls()
        cell_count = struct.unpack_from(">H", view, pos)[0]
        pos += 2
        for _ in range(cell_count):
            kind_pos, value_pos, n, top_count = struct.unpack_from(">BBHH", view, pos)
            pos += 6
            kind = KINDS[kind_pos]
            value = FACET_POOLS[kind][value_pos]
            top = []
            for _ in range(top_count):
                marker = view[pos]
                pos += 1
                if marker != WIDE_MARKER:
                    top.append(id_table[marker])
                else:
                    ref = struct.unpack_from(">H", view, pos)[0]
                    pos += 2
                    top.append(id_table[ref])
            instance._stats[(kind, value)] = [n, top]
        return instance
