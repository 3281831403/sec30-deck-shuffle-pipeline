"""Reporting: fold the model, answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The exact 18 names a summary carries -- no more, no fewer.
``build(pipe, answers, truth=None, snapshot=None) -> dict``
    Build the operational summary for one pipeline and its latest answers.
"""

from __future__ import annotations

import hashlib

FIELDS = ('dealt', 'kept', 'dropped', 'dropped_by_reason', 'draws', 'answered',
          'refused', 'matched', 'match_share', 'intake_cost', 'index_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _quality(answers, truth):
    if not truth:
        return 0, 0.0
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    share = float(correct) / seen if seen else 0.0
    return correct, share


def build(pipe, answers, truth=None, snapshot=None):
    """Build the 18-field operational summary."""
    metrics = pipe.metrics()
    if snapshot is None:
        snapshot = pipe.snapshot()
    from .pipeline import HEADER as snapshot_header
    index_dump = snapshot[len(snapshot_header):]
    matched, share = _quality(answers, truth)
    summary = {
        SEEN: int(pipe._rows_seen),
        KEPT: int(pipe._rows_kept),
        DISCARDED: int(pipe._rows_refused),
        REASONS: dict(sorted(pipe._reasons.items())),
        PROBES: int(pipe._probes_seen),
        ANSWERED: len(answers),
        REFUSED: int(pipe._probes_refused),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: pipe.index.entries(),
        DIGEST: hashlib.sha256(index_dump).hexdigest(),
        BYTES: len(snapshot),
    }
    assert set(summary) == set(FIELDS)
    return summary
