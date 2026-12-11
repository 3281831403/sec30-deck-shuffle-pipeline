"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model; refused rows never reach the counters.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *accepted* probe, in input order.
``Pipeline.snapshot() -> bytes``
    One order-independent byte string for the whole stored state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the model and the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"DKD1"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._rows_seen = 0
        self._rows_kept = 0
        self._rows_refused = 0
        self._reasons = {}
        self._probes_seen = 0
        self._probes_refused = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        # New rows invalidate cached counters so no stale answer survives.
        self._cache.clear()
        self._rows_seen += len(rows)
        self._rows_kept += len(batch["accepted"])
        self._rows_refused += len(batch["rejected"])
        for item in batch["rejected"]:
            reason = item["reason"]
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        result = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        self._answers = result["accepted"]
        self._probes_seen += len(requests)
        self._probes_refused += len(result["rejected"])
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(self._answers))
        ingest.bump(self._meter, "refused_requests", len(result["rejected"]))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        return HEADER + self._index.dump()

    def report(self, truth=None):
        return report_module.build(self, self._answers, truth)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(pipe, answers, truth, snapshot)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
