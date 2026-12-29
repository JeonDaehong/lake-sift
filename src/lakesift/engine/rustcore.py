"""Row fingerprints of a DuckDB side by the compiled module ``lakesift._rust`` (Rust).

Against a database the file side must compute the md5 of the same canonical text as the database.
DuckDB can do that in SQL (``_SideSQL.scan_sql``), but builds many intermediate strings. Here
DuckDB only reads the rows and hands them over as Arrow batches, and the module does the rest on
several threads. The numbers are the same, bucket by bucket (``tests/test_rust_core.py``).

The module is optional: a pure Python install has no ``_rust`` and DuckDB does the work. Set
``LAKESIFT_RUST=0`` to do without it. :class:`Scan` records which one ran.
"""

from __future__ import annotations

import contextlib
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING

from lakesift import rules

from . import normalize as n

if TYPE_CHECKING:
    from .bucket import _SideSQL

# Raised together with rust/src/lib.rs when the meaning of an argument or result changes, so that
# a module left over from another version is not used.
REVISION = 1

_BATCH_ROWS = 16_384
_MAX_BUDGET = 256 * 2**20  # bytes of batches waiting for or being worked on by the threads
_KEY_BYTES = 16  # per key for the duplicate check: 8, twice while the parts are put together


class RustCoreError(RuntimeError):
    """The module failed. The scan has no result; nothing may be concluded from it."""


@dataclass
class Scan:
    """What :func:`lakesift.engine.bucket._scan` returns for one side."""

    buckets: dict[int, tuple[int, int, int, int]]  # rows, hash sum, 0, NULL keys
    duplicates: int
    by: str  # who computed the fingerprints: "rust", or the dialect's name
    note: str | None = None  # why not Rust, where it could have been
    unique_index: str | None = None  # the index that made the duplicate-key check needless

    @property
    def key_check(self) -> str:
        """How duplicate keys were looked for, for the report."""
        if self.unique_index is None:
            return "every row"
        return f"not needed: unique index {self.unique_index}"


def load():
    """``(module, None)``, or ``(None, why there is none)``."""
    if os.environ.get("LAKESIFT_RUST", "").strip().lower() in ("0", "off", "false", "no"):
        return None, "turned off by LAKESIFT_RUST"
    try:
        from lakesift import _rust
    except ImportError as e:
        missing = isinstance(e, ModuleNotFoundError) or "cannot import name" in str(e)
        return None, "not part of this installation" if missing else f"cannot be loaded ({e})"
    if getattr(_rust, "REVISION", None) != REVISION:
        return None, "from another version of lake-sift"
    return _rust, None


def _column(d, plan: n.ColumnPlan, left: bool) -> tuple[str, str]:
    """The SQL that reads a column for the module, and the form it turns the values into."""
    c = d.quote(plan.name)
    fam = plan.left_family if left else plan.right_family
    mode = plan.left_mode if left else plan.right_mode
    typ = plan.left_type if left else plan.right_type
    if mode == n.M_EXACT or mode in n.EXACT_AS_FLOAT_MODES:
        form = "exact" if mode == n.M_EXACT else mode
        if rules.DECIMAL_TYPE.fullmatch(typ):
            return c, form
        if n.fits_int64(typ):
            return f"CAST({c} AS BIGINT)", form
        if typ == "UBIGINT":
            return f"CAST({c} AS DECIMAL(20,0))", form
    elif mode == n.M_FLOAT:
        return f"CAST({c} AS DOUBLE)", "float"
    elif mode == n.M_BOOL:
        return c, "bool"
    elif mode == n.M_TEXT:
        return f"CAST({c} AS VARCHAR)", "text"
    elif mode == n.M_BLOB:
        return c, "blob"
    elif mode in _COUNTS:
        return (f"CAST({c} AS TIMESTAMP)" if fam == n.TS else c), _COUNTS[mode]
    # 128-bit integers and UUIDs have no Arrow type of their own: DuckDB prints them
    return d.fp_canon(c, fam, mode, typ), "raw"


_COUNTS = {n.M_DATE: "count", n.M_TS_US: "count", n.M_TS_NS: "count", n.M_US_AS_NS: "count_e3",
           n.M_DATE_US: "count_e6", n.M_DATE_NS: "count_e9"}


def key_parts(side, rows: int) -> int:
    from .bucket import _key_parts

    return _key_parts(rows, side.memory_limit())


def scan(module, sql: "_SideSQL", buckets: int, distinct_keys: bool, rows: int) -> Scan | str:
    """The portable bucket scan of ``sql.side``, a DuckDB side. ``rows``: its estimated row
    count, 0 if unknown. A string says why the module cannot do it (nothing has been read then).

    Raises RustCoreError when it fails on the way."""
    side, d = sql.side, sql.d
    cols = [_column(d, p, sql.left) for p in (*sql.key_plans, *sql.col_plans)]
    memory = side.memory_limit()
    budget = min(_MAX_BUDGET, memory // 8) if memory else _MAX_BUDGET
    # The keys are held outside DuckDB's memory; when they take too much of it DuckDB checks them.
    split = distinct_keys and memory is not None and rows * _KEY_BYTES > memory // 4
    query = f"SELECT {', '.join(f'{e} AS c{i}' for i, (e, _) in enumerate(cols))} FROM {side.source_sql()}"
    reader = side.arrow_reader(query, _BATCH_ROWS)
    try:
        found, dups = module.scan_md5(
            reader, [form for _, form in cols], keys=len(sql.key_plans), int_key=sql.int_key,
            buckets=buckets, digest=sql.digest, distinct=distinct_keys and not split,
            threads=side.threads(), budget=budget)
    except module.Unsupported as e:
        return f"cannot read these columns ({e})"
    except RuntimeError as e:
        raise RustCoreError(f"the Rust core failed while reading {side.label}: {e}") from None
    finally:
        with contextlib.suppress(Exception):  # an unread rest would block the connection
            reader.close()
    if split:
        parts = key_parts(side, rows)
        dups = sum(int(side.run(sql.duplicates_sql(i, parts), scan=True)[0][0])
                   for i in range(parts))
    return Scan({b: (count, total, 0, nulls) for b, count, total, nulls in found}, dups, "rust")
