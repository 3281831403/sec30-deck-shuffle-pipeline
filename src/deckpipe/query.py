"""Probe answering: turn valid probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.
``answer_all(index, cache, requests, meter=None) -> {"accepted": [answer, ...],
"rejected": [...]}``
    Refuse malformed probes (and duplicate rids inside the batch) and answer
    the accepted ones in their relative input order.

Cost model
----------
Every probe costs one ``query_ops`` lookup unit; a cache miss additionally
pays two units (one index read and one store), so replays cost strictly less.
"""

from __future__ import annotations

from .ingest import bump, request_batch


def answer(index, cache, request, meter=None):
    """Answer one canonical probe, using the cache first."""
    kind = request["facet"]
    value = request["key"]
    stat = cache.lookup(kind, value, meter)
    if stat is None:
        # A miss pays two extra units: one index read and one cache refill.
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops", 2)
        cache.store(kind, value, stat, meter)
    total = int(stat["n"])
    head = list(stat["top"])[: request["want"]]
    return {"rid": request["rid"], "total": total, "head": head}


def answer_all(index, cache, requests, meter=None):
    """Validate every probe and answer the accepted ones in input order."""
    batch = request_batch(requests, meter)
    answers = [answer(index, cache, request, meter)
               for request in batch["accepted"]]
    return {"accepted": answers, "rejected": batch["rejected"]}
