"""Bucket-hash comparison engine for large tables across engines.

The public entry point is :func:`compare` with two :class:`~lakesift.engine.sides.Side` objects.
This package is new in the 0.7 line and does not change the existing ``lakesift.diff`` API.
"""

from .bucket import (
    DIFFERENT,
    SAME,
    UNKNOWN,
    BucketScan,
    EngineError,
    EngineOptions,
    EngineResult,
    compare,
    scan_buckets,
)
from .sides import DuckDBSide, PostgresSide, Side, SideError
from .warehouses import DatabricksSide, RedshiftSide

__all__ = [
    "compare", "scan_buckets", "BucketScan", "EngineOptions", "EngineResult", "EngineError", "Side", "SideError",
    "DuckDBSide", "PostgresSide", "RedshiftSide", "DatabricksSide", "SAME", "DIFFERENT", "UNKNOWN",
]
