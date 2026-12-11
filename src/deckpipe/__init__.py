"""牌堆洗牌发牌.

Records are 牌 over one deck shuffling and dealing run.  A probe asks how many
records share one family value and which leading identifiers come back."""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
