"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  Capacity ``0`` disables
    caching; capacity ``1`` keeps only the most recent entry.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent or disabled.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``, evicting the least recently used entry past capacity.
``peek(kind, value) -> dict | None``
    Reads without touching counters, metrics or recency.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes`` / ``Cache.load(data, index) -> Cache``
    Encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 36
HEADER = b"DKC1"


class Cache:
    """Front store of per-key counters with an LRU bound."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        # (kind, value) -> {"n": int, "top": list}
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return slot

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        snapshot = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = snapshot
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else dict(slot)

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data, index, capacity=DEFAULT_CAPACITY):
        if not data.startswith(HEADER):
            raise ValueError("bad cache header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls(index, capacity=capacity)
        for kind, value, n, top in payload:
            instance.store(kind, value, {"n": int(n), "top": list(top)})
        return instance
