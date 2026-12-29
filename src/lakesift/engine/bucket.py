"""Bucket-hash diff engine: T3 bucket checksums, T4 row compare, recheck.

Flow for one table pair:

1. **T3 scan** — one query per side. Rows are spread over ``B`` buckets by a hash of the
   canonical key (no sort order, so collations and text keys do not matter). Per bucket the engine
   gets ``count``, the exact sum of the rows' 64-bit hashes (see :class:`_SideSQL`) and the
   number of NULL keys. Both sides run concurrently.
2. Buckets whose checksums differ are drilled into; if more than ``full_fetch_ratio`` of the
   buckets differ, all rows are fetched instead (a scattered 1% difference touches nearly every
   bucket).
3. **T4 fetch + compare** — one more query per side returns the canonical text of every column
   for the selected buckets; a local DuckDB joins them by key and reports added, removed and
   changed rows.
4. **Recheck** — when a side is live, the differing keys are read again in a fresh snapshot after
   ``recheck_delay`` seconds. A difference that disappeared was in flight (not reported), one that
   repeats exactly is confirmed, one that changed is undetermined.

Verdicts and exit codes: any confirmed difference → ``different`` (1); otherwise
anything undetermined → ``unknown`` (2); only a fully verified match is ``same`` (0).
"""

from __future__ import annotations

import contextlib
import math
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Sequence

import duckdb
import pyarrow as pa

from lakesift import _spill

from . import normalize as n
from . import rustcore
from .rustcore import Scan
from .sides import DuckDBSide, Side
from .typed_hash import pair_args

SAME, DIFFERENT, UNKNOWN = "same", "different", "unknown"
EXIT_CODES = {SAME: 0, DIFFERENT: 1, UNKNOWN: 2}


class EngineError(RuntimeError):
    """The comparison cannot produce a trustworthy verdict (exit 2)."""


@dataclass
class EngineOptions:
    bucket_rows: int = 2000
    max_buckets: int = 65536
    buckets: int | None = None  # fixed bucket count (tests, tuning)
    full_fetch_ratio: float = 0.3
    allow_duplicates: bool = False
    # Count distinct keys in the bucket scan (costly: ~6 s per 1M rows on Postgres). Without it the
    # key is checked for duplicates only in the rows fetched from differing buckets. That never
    # turns a difference into "same": the bucket sums compare the whole multiset of rows.
    verify_key_unique: bool = False
    # "auto": the engine's own hash when both sides are the same engine with the same column
    # types ("native"), or both are DuckDB with differing ones ("typed"); else the portable md5
    # of the canonical text. "portable" forces the cross-engine form.
    fingerprint: str = "auto"
    recheck: bool | None = None  # None: recheck when either side is live
    recheck_delay: float = 0.0
    recheck_rounds: int = 1


@dataclass(frozen=True)
class DiffItem:
    kind: str  # "removed" (only left), "added" (only right), "changed"
    key: tuple[str, ...]
    bucket: int
    detail: tuple  # removed/added: row values; changed: ((column, left, right), ...)

    @property
    def identity(self) -> tuple:
        return (self.kind, self.key, self.detail)


@dataclass
class EngineResult:
    verdict: str
    key: list[str]
    columns: list[n.ColumnPlan]
    only_left_columns: list[str]
    only_right_columns: list[str]
    rows_left: int
    rows_right: int
    buckets: int
    differing_buckets: int
    fetch_mode: str  # "none" | "buckets" | "all"
    diffs: list[DiffItem]
    transient: list[DiffItem]
    undetermined: list[DiffItem]
    rechecks: int
    key_uniqueness: str
    fingerprint: str
    pinned: dict[str, bool]
    metrics: dict[str, dict[str, Any]]
    collision_bound: float
    window: tuple[float, float]
    notes: list[str] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        return EXIT_CODES[self.verdict]

    def of_kind(self, kind: str) -> list[DiffItem]:
        return [d for d in self.diffs if d.kind == kind]

    def to_dict(self) -> dict[str, Any]:
        def item(d: DiffItem) -> dict[str, Any]:
            out: dict[str, Any] = {"kind": d.kind, "key": list(d.key)}
            if d.kind == "changed":
                out["cells"] = [{"column": c, "left": l, "right": r} for c, l, r in d.detail]
            else:
                out["row"] = list(d.detail)
            return out

        return {
            "verdict": self.verdict,
            "exit_code": self.exit_code,
            "counts": {
                "different": len(self.diffs),
                "unknown": len(self.undetermined),
                "in_flight": len(self.transient),
                "removed": len(self.of_kind("removed")),
                "added": len(self.of_kind("added")),
                "changed": len(self.of_kind("changed")),
            },
            "key": self.key,
            "columns": [
                {"name": c.name, "left_type": c.left_family, "right_type": c.right_family,
                 "compared_as": c.precision, "notes": list(c.notes)}
                for c in self.columns
            ],
            "only_left_columns": self.only_left_columns,
            "only_right_columns": self.only_right_columns,
            "rows": {"left": self.rows_left, "right": self.rows_right},
            "buckets": {"total": self.buckets, "differing": self.differing_buckets,
                        "fetch_mode": self.fetch_mode},
            "diffs": [item(d) for d in self.diffs],
            "undetermined": [item(d) for d in self.undetermined],
            "in_flight": [item(d) for d in self.transient],
            "rechecks": self.rechecks,
            "key_uniqueness": self.key_uniqueness,
            "fingerprint": self.fingerprint,
            "pinned": self.pinned,
            "metrics": self.metrics,
            "collision_bound": self.collision_bound,
            "window": {"start": self.window[0], "end": self.window[1]},
            "notes": self.notes,
        }


# ---------------------------------------------------------------------------------------------


# Kinds of key column whose values are different by the comparison rules whenever a PostgreSQL
# index calls them different.
_INDEXED_AS_COMPARED = frozenset({n.INT, n.DECIMAL, n.BOOL, n.TEXT, n.DATE, n.TS, n.TSTZ, n.UUID,
                                  n.BLOB})
_P = 2147483647  # 2^31 - 1, prime
_MULT = 1103515245


def int_key_bucket(k: int, buckets: int) -> int:
    """Reference for the integer-key bucket expression (tests, benchmarks)."""
    return (((k % _P) * _MULT) % _P) % buckets


class _SideSQL:
    """The SQL one side runs, generated from the column plans.

    Three fingerprint strategies for the T3 scan; all must map different rows to different
    fingerprints (correctness) and should map equal rows to equal fingerprints (else only extra
    drill-down, never a wrong verdict, because T4 compares the portable canonical values exactly):

    * ``portable`` (sides on different engines): md5 over the length-prefixed canonical text of
      :mod:`lakesift.engine.normalize`, identical bytes on every engine.
    * ``native`` (both sides on the same engine, same column types): the engine's own 64-bit
      hash (:meth:`Dialect.native_hash`), of the typed values in DuckDB and of the row's exact
      text in Postgres (shortest round-trip floats, so different doubles never print the same).
      2-4x cheaper; equal values printed with a different scale (``1.10`` vs ``1.1``) only cost a
      drill-down.
    * ``typed`` (both sides DuckDB, some column types differ): DuckDB's hash of the values
      brought to one common form per column pair (:func:`lakesift.engine.typed_hash.pair_args`).

    A single integer key (on both sides) is bucketed by a multiplicative mix mod B — no hashing.
    """

    def __init__(self, side: Side, key: Sequence[str], key_plans: Sequence[n.ColumnPlan],
                 col_plans: Sequence[n.ColumnPlan], left: bool, strategy: str,
                 digest: bool = False) -> None:
        d = side.dialect
        self.side, self.d, self.strategy = side, d, strategy
        self.left, self.digest = left, digest

        def mode(plan: n.ColumnPlan) -> str:
            return plan.left_mode if left else plan.right_mode

        def canon(plan: n.ColumnPlan, fp: bool = False) -> str:
            fam = plan.left_family if left else plan.right_family
            typ = plan.left_type if left else plan.right_type
            f = d.fp_canon if fp else d.canon
            return f(d.quote(plan.name), fam, mode(plan), typ)

        def fields(plans):
            return [d.field(canon(p, True), mode(p), digest) for p in plans]

        self._canon = lambda plans: [canon(p) for p in plans]
        self.key_plans, self.col_plans = key_plans, col_plans
        # bucket-scan fingerprint text (exact but cheaper float form)
        self.key_text = d.concat(fields(key_plans))
        self.full_text = d.concat(fields(key_plans) + fields(col_plans))
        self.null_key = " OR ".join(f"{d.quote(k)} IS NULL" for k in key)
        # Both sides must bucket alike, so the test reads the types of both sides.
        self.int_key = (len(key_plans) == 1 and n.fits_int64(key_plans[0].left_type)
                        and n.fits_int64(key_plans[0].right_type))

        def typed(plans):
            return [(d.quote(p.name), p.left_family, p.left_type) if left
                    else (d.quote(p.name), p.right_family, p.right_type) for p in plans]

        self.key_cols = [d.quote(k) for k in key]
        self.key_typed = typed(key_plans)
        self.all_typed = self.key_typed + typed(col_plans)
        if strategy == "typed":
            def args(plans):
                return [a for p in plans for a in pair_args(d, p)[0 if left else 1]]

            self.key_args = args(key_plans)
            self.all_args = self.key_args + args(col_plans)

    def _row_hash(self) -> str:
        if self.strategy == "typed":
            return self.d.row_hash(self.all_args, 0)
        return self.d.native_hash(self.all_typed, 0)

    def _key_id(self) -> str:
        """Hash that tells this side's own keys apart (the duplicate check never looks across)."""
        return self.d.native_hash(self.key_typed, 2)

    # canonical text of the fetched rows (compare() only)
    @property
    def key_canon(self) -> list[str]:
        return self._canon(self.key_plans)

    @property
    def col_canon(self) -> list[str]:
        return self._canon(self.col_plans)

    def bucket_expr(self, buckets: int) -> str:
        """Bucket of a raw source row (same function on both sides)."""
        b = int(buckets)
        if self.int_key:
            # Multiplicative mix so stepped keys (multiples of B, of 1000, ...) still spread.
            # Every intermediate fits in a signed 64-bit integer on every engine.
            k = self.key_cols[0]
            m = f"((CAST({k} AS BIGINT) % {_P} + {_P}) % {_P})"
            return f"coalesce((({m} * {_MULT}) % {_P}) % {b}, 0)"
        if self.strategy == "native":
            return f"((({self.d.native_hash(self.key_typed, 1)}) % {b} + {b}) % {b})"
        if self.strategy == "typed":
            return f"({self.d.row_hash(self.key_args, 1)} % {b})"
        return f"({self.d.hex32('md5(' + self.key_text + ')', 1)} % {b})"

    def scan_sql(self, buckets: int, distinct_keys: bool, only_oid: int | None = None) -> str:
        """``only_oid``: count, in place of the distinct keys, the rows that come from the
        PostgreSQL table with this oid."""
        d, src = self.d, self.side.source_sql()
        nk = f"CASE WHEN {self.null_key} THEN 1 ELSE 0 END"
        dk = "count(DISTINCT __kt)" if distinct_keys else "count(*)"
        if only_oid is not None:
            dk = f"count(*) FILTER (WHERE __kt = {int(only_oid)})"
        if self.strategy in ("native", "typed"):
            # One reference to the hash and no optimization fence, so the engine can run this as
            # a parallel aggregate. sum() of 64-bit values is exact (numeric / HUGEINT).
            kt = self._key_id() if only_oid is None else "tableoid"
            l1 = (f"SELECT {self.bucket_expr(buckets)} AS __b, "
                  f"{self._row_hash()} AS __h, "
                  f"{kt} AS __kt, {nk} AS __nk FROM {src}")
            return (f"SELECT __b, count(*), sum(__h), 0, {dk}, sum(__nk) FROM ({l1}) l1 GROUP BY __b")
        # Portable: md5 of the canonical text, first 64 bits as a signed integer. Every canonical
        # value appears once in the row text and there is no fence, so Postgres can run the scan
        # as a parallel aggregate (an OFFSET 0 fence kept the projection in the leader).
        kt = self.key_text if only_oid is None else "tableoid"
        l0 = (f"SELECT {self.bucket_expr(buckets)} AS __b, md5({self.full_text}) "
              f"AS __rh, {kt} AS __kt, {nk} AS __nk FROM {src}")
        l1 = f"SELECT __b, {d.hex64('__rh')} AS __h, __kt, __nk FROM ({l0}) l0"
        return f"SELECT __b, count(*), sum(__h), 0, {dk}, sum(__nk) FROM ({l1}) l1 GROUP BY __b"

    def duplicates_sql(self, part: int, parts: int) -> str:
        """Rows beyond the first of their key, among the keys of one of ``parts`` parts. Keys are
        told apart by a 64-bit hash, so two different ones can count as one."""
        return (f"SELECT count(*) - count(DISTINCT __kt) FROM (SELECT {self._key_id()} AS __kt "
                f"FROM {self.side.source_sql()}) k WHERE __kt % {int(parts)} = {int(part)}")

    def key_hash_sql(self) -> str:
        """On PostgreSQL, rows beyond the first of their key's 64-bit hash: zero means no
        duplicates for certain (equal keys have equal hashes), anything else has to be counted
        by :meth:`exact_duplicates_sql`. Sorting the hashes is much cheaper than sorting text."""
        return ("SELECT count(*) - count(DISTINCT __k) FROM (SELECT "
                f'hashtextextended(({self.key_text}) COLLATE "C", 0) AS __k '
                f"FROM {self.side.source_sql()}) k")

    def exact_duplicates_sql(self, part: int = 0, parts: int = 1) -> str:
        """The same number from the keys themselves."""
        src = self.side.source_sql()
        if self.d.name == "duckdb":
            keys = self.key_text if self.strategy == "portable" else ", ".join(self.key_cols)
            some = f" WHERE hash({keys}) % {int(parts)} = {int(part)}" if parts > 1 else ""
            return (f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n FROM {src}{some} "
                    f"GROUP BY {keys}) k")
        # PostgreSQL. All NULL integers are one key, as in the text of the key.
        key = (f"CAST({self.key_cols[0]} AS bigint)" if self.int_key
               else f'({self.key_text}) COLLATE "C"')
        return ("SELECT count(*) - count(DISTINCT __k) - "
                "(CASE WHEN count(*) > count(__k) THEN 1 ELSE 0 END) "
                f"FROM (SELECT {key} AS __k FROM {src}) k")

    def unique_index(self) -> tuple[str, int] | None:
        """A unique index that makes the duplicate-key check needless (:meth:`Side.unique_index`),
        looked for only when every key column is compared as it is: a key that is converted first
        (a bigint compared with a double) can be equal where the column is not."""
        plans = [(p.left_family, p.left_mode) if self.left else (p.right_family, p.right_mode)
                 for p in self.key_plans]
        if any(fam not in _INDEXED_AS_COMPARED or mode != n.own_mode(fam) for fam, mode in plans):
            return None
        return self.side.unique_index([p.name for p in self.key_plans])

    def fetch_sql(self, buckets: int, which: Sequence[int] | None) -> str:
        """Canonical rows of the selected buckets; the bucket filter runs before canonicalizing."""
        src = self.side.source_sql()
        cols = [f"{c} AS __k{i}" for i, c in enumerate(self.key_canon)]
        cols += [f"{c} AS __c{i}" for i, c in enumerate(self.col_canon)]
        inner = f"SELECT *, {self.bucket_expr(buckets)} AS __b FROM {src}"
        sql = f"SELECT {', '.join(cols)}, __b FROM ({inner}) s"
        if which is not None:
            # Bucket numbers are ints the engine computed; never user input.
            sql += f" WHERE __b IN ({', '.join(str(int(b)) for b in sorted(which))})"
        return sql


def _plans(left: Side, right: Side, key: Sequence[str], columns: Sequence[str] | None,
           exclude: Sequence[str]):
    lcols, rcols = left.columns(), right.columns()
    ltype, rtype = dict(lcols), dict(rcols)
    for k in key:
        if k not in ltype or k not in rtype:
            raise EngineError(f"key column {k!r} is missing on the "
                              f"{'left' if k not in ltype else 'right'} side")
    excluded = set(exclude) | set(key)
    if columns is not None:
        wanted = [c for c in columns if c not in excluded]
        for c in wanted:
            if c not in ltype or c not in rtype:
                raise EngineError(f"column {c!r} is missing on the "
                                  f"{'left' if c not in ltype else 'right'} side")
    else:
        wanted = [c for c, _ in lcols if c in rtype and c not in excluded]
    only_left = [c for c, _ in lcols if c not in rtype and c not in excluded and
                 (columns is None or c in columns)]
    only_right = [c for c, _ in rcols if c not in ltype and c not in excluded and
                  (columns is None or c in columns)]
    rule_l, rule_r = left.dialect.rule_type, right.dialect.rule_type

    def plan(c: str, is_key: bool) -> n.ColumnPlan:
        lt, rt = rule_l(ltype[c]), rule_r(rtype[c])
        try:
            return n.plan_column(c, n.family_of(lt), n.family_of(rt), lt, rt, key=is_key)
        except n.NormalizeError as e:
            raise EngineError(str(e)) from None

    key_plans = [plan(k, True) for k in key]
    col_plans = [plan(c, False) for c in wanted]
    for p in key_plans + col_plans:
        for mode, fam, dialect in ((p.left_mode, p.left_family, left.dialect),
                                   (p.right_mode, p.right_family, right.dialect)):
            if mode in n.EXACT_AS_FLOAT_MODES and fam == n.DECIMAL and not dialect.exact_decimal_float:
                raise EngineError(f"column {p.name!r}: a {dialect.name} decimal cannot be compared "
                                  "with a float exactly; cast one side first")
    return key_plans, col_plans, only_left, only_right


# Upper bound of one field in the row text when text enters it as its md5 (a decimal of 38
# digits, a float, a timestamp in nanoseconds, quotes and separator).
_FIELD_BYTES = 64


def _digest_text(left: Side, right: Side, plans: Sequence[n.ColumnPlan]) -> bool:
    """Whether text values enter the row text as their md5, on both sides alike: one engine has
    a limit on string length. EngineError when even so a row could exceed it."""
    limits = [d.max_text for d in (left.dialect, right.dialect) if d.max_text is not None]
    if limits and len(plans) * _FIELD_BYTES > min(limits):
        raise EngineError(f"{len(plans)} columns make a row text longer than the {min(limits)} "
                          "bytes a string can hold")
    return bool(limits)


# How likely it is that a bucket with a difference has equal checksums on both sides, if the row
# hash behaves like a random function: 2^-64 that two different rows share a 64-bit hash, plus
# 2^-64 that different hashes add up to the same exact sum. An estimate for data that is not
# made to collide: DuckDB's hash() and Postgres' hashtextextended() are not cryptographic.
_BUCKET_COLLISION = 2.0 ** -63


def _both(fn, left_arg, right_arg):
    """Run ``fn`` for both sides concurrently (each side has its own connection)."""
    with ThreadPoolExecutor(max_workers=2) as pool:
        lf = pool.submit(fn, *left_arg)
        rf = pool.submit(fn, *right_arg)
        return lf.result(), rf.result()


def _strategy(opt: EngineOptions, left: Side, right: Side, plans: Sequence[n.ColumnPlan]) -> str:
    """The fingerprint both sides compute (see :class:`_SideSQL`)."""
    same_engine = left.dialect.name == right.dialect.name
    # The native hash reads typed values, so it is used only when every compared column has
    # the same type on both sides; a DuckDB hash() of TRUE equals that of the integer 1.
    same_types = all(p.left_type == p.right_type for p in plans)
    if opt.fingerprint == "native" and not (same_types and same_engine):
        raise EngineError("the native fingerprint needs the same engine and the same column "
                          "types on both sides; use the portable one")
    if opt.fingerprint == "typed" and not (same_engine and left.dialect.supports_typed):
        raise EngineError("the typed fingerprint needs DuckDB on both sides; use the portable one")
    if opt.fingerprint != "auto":
        return opt.fingerprint
    if same_engine and left.dialect.supports_native and same_types:
        return "native"
    return "typed" if same_engine and left.dialect.supports_typed else "portable"


# Memory count(DISTINCT) takes per key in DuckDB (measured: about 22 bytes; some room added).
_KEY_BYTES = 32
_MAX_KEY_PARTS = 64


def _key_parts(rows: int, memory: int | None) -> int:
    """In how many parts to check ``rows`` keys (both sides together) for duplicates.

    One, inside the bucket scan, while the keys fit in ``memory``. Past it DuckDB spills them to
    disk (100M rows a side at 2 GB: 25 s, of which the check is most) or fails; then each part
    reads the key columns again and keeps only its share of the keys, half the memory at most."""
    need = rows * _KEY_BYTES
    if not memory or need <= memory:
        return 1
    return min(_MAX_KEY_PARTS, math.ceil(need / (memory / 2)))


def _scan(sql: _SideSQL, buckets: int, distinct_keys: bool, key_parts: int = 1,
          rows: int = 0) -> Scan:
    """Per bucket (rows, hash sum, 0, NULL keys), and the number of duplicate key rows (0 when
    not asked for)."""
    note = None
    if sql.strategy == "portable" and isinstance(sql.side, DuckDBSide) and sql.d.name == "duckdb":
        module, note = rustcore.load()
        if module is not None:
            done = rustcore.scan(module, sql, buckets, distinct_keys, rows)
            if isinstance(done, Scan):
                if done.duplicates and not sql.int_key:
                    done.duplicates = _confirmed(sql, rustcore.key_parts(sql.side, rows))
                return done
            note = done
    apart = distinct_keys and sql.side.separate_key_check
    index = sql.unique_index() if apart else None
    split = distinct_keys and key_parts > 1
    found = sql.side.run(sql.scan_sql(buckets, distinct_keys and not split and not apart,
                                      index and index[1]), scan=True)
    out = {int(b): (int(c), int(h), int(l), int(nk or 0)) for b, c, h, l, _, nk in found}
    if index and any(int(r[1]) != int(r[4]) for r in found):
        index = None  # rows from elsewhere: a child table that was attached after the snapshot
    if index:
        return Scan(out, 0, sql.d.name, note, unique_index=index[0])
    if apart:
        dups = 1 if sql.int_key else sql.side.count_duplicates(sql.key_hash_sql())
        if dups:
            dups = sql.side.count_duplicates(sql.exact_duplicates_sql())
    elif split:
        dups = sum(int(sql.side.run(sql.duplicates_sql(i, key_parts), scan=True)[0][0])
                   for i in range(key_parts))
    else:
        dups = sum(int(r[1]) - int(r[4]) for r in found)
    if dups and not apart and sql.strategy != "portable":
        dups = _confirmed(sql, key_parts)
    return Scan(out, dups, sql.d.name, note)


def _confirmed(sql: _SideSQL, parts: int) -> int:
    """The number of duplicate key rows, counted again by the keys themselves. The check before
    it used 64 bits per key: among 10^8 different keys two share them in about 1 of 3,700 runs,
    and that must not end as "has duplicate keys"."""
    parts = 1 if parts == 1 else min(_MAX_KEY_PARTS, 4 * parts)  # keys take more room than hashes
    return sum(sql.side.count_duplicates(sql.exact_duplicates_sql(i, parts)) for i in range(parts))


def _scan_both(lsql: _SideSQL, rsql: _SideSQL, buckets: int, distinct_keys: bool, rows: int):
    """Scan both sides at once. ``rows``: the larger side's estimated row count, 0 if unknown."""
    parts = 1
    if distinct_keys and "portable" not in (lsql.strategy, rsql.strategy):
        parts = _key_parts(2 * rows, lsql.side.memory_limit())
    with contextlib.ExitStack() as stack:
        for s in (lsql.side, rsql.side):
            if isinstance(s, DuckDBSide):
                stack.enter_context(s.any_order())  # sums do not depend on the order
        return _both(_scan, (lsql, buckets, distinct_keys, parts, rows),
                     (rsql, buckets, distinct_keys, parts, rows))


def _store() -> "duckdb.DuckDBPyConnection":
    """Private DuckDB for T4; capped memory, spills to a directory of its own."""
    con = duckdb.connect()
    con.execute("SET memory_limit = '1GB'")
    con.execute("SET enable_progress_bar = false")  # see core.connect
    _spill.attach(con)
    con.execute("SET preserve_insertion_order = false")
    return con


def _fetch(sql: _SideSQL, buckets: int, which: Sequence[int] | None, width: int,
           store, table: str) -> int:
    """Stream the canonical rows of the selected buckets into ``store.<table>``."""
    names = [f"__k{i}" for i in range(width)] + \
        [f"__c{i}" for i in range(len(sql.col_canon))] + ["__b"]
    cur = store.cursor()
    try:
        cur.execute(f"CREATE OR REPLACE TABLE {table} ("
                    + ", ".join(f"{c} VARCHAR" for c in names[:-1]) + ", __b BIGINT)")
        total = 0
        for rows in sql.side.stream(sql.fetch_sql(buckets, which)):
            cols = list(zip(*rows))
            arrays = [pa.array(c, type=pa.string()) for c in cols[:-1]]
            arrays.append(pa.array([int(b) for b in cols[-1]], type=pa.int64()))
            batch = pa.Table.from_arrays(arrays, names=names)  # noqa: F841 - read by DuckDB
            cur.execute(f"INSERT INTO {table} SELECT * FROM batch")
            total += len(rows)
        return total
    finally:
        cur.close()


def _compare_rows(con, nkey: int, col_names: Sequence[str],
                  allow_duplicates: bool) -> list[DiffItem]:
    """T4: join the fetched canonical rows (tables ``lt``/``rt`` in ``con``) by key."""
    try:
        ks = [f"__k{i}" for i in range(nkey)]
        cs = [f"__c{i}" for i in range(len(col_names))]
        on = " AND ".join(f"l.{k} = r.{k}" for k in ks)
        klist = ", ".join(ks)
        out: list[DiffItem] = []

        def vals(row, start):
            return tuple(row[start:])

        if not allow_duplicates:
            for name, t in (("left", "lt"), ("right", "rt")):
                dups = con.execute(f"SELECT count(*) FROM (SELECT {klist} FROM {t} GROUP BY ALL "
                                   f"HAVING count(*) > 1)").fetchone()[0]
                if dups:
                    raise EngineError(f"duplicate key(s) on the {name} side ({dups} key value(s) in "
                                      "the differing buckets); pass allow_duplicates for a "
                                      "multiset comparison")
        if allow_duplicates:
            con.execute(f"CREATE TEMP TABLE dupk AS SELECT {klist} FROM (SELECT {klist} FROM lt "
                        f"GROUP BY ALL HAVING count(*) > 1 UNION SELECT {klist} FROM rt GROUP BY ALL "
                        f"HAVING count(*) > 1)")
            dup_on = " AND ".join(f"x.{k} = d.{k}" for k in ks)
            con.execute(f"CREATE TEMP VIEW lu AS SELECT * FROM lt x WHERE NOT EXISTS "
                        f"(SELECT 1 FROM dupk d WHERE {dup_on})")
            con.execute(f"CREATE TEMP VIEW ru AS SELECT * FROM rt x WHERE NOT EXISTS "
                        f"(SELECT 1 FROM dupk d WHERE {dup_on})")
            allc = ", ".join(ks + cs)
            surplus = con.execute(
                f"WITH lm AS (SELECT {allc}, any_value(__b) AS __b, count(*) AS n FROM lt x "
                f"WHERE EXISTS (SELECT 1 FROM dupk d WHERE {dup_on}) GROUP BY ALL), "
                f"rm AS (SELECT {allc}, any_value(__b) AS __b, count(*) AS n FROM rt x "
                f"WHERE EXISTS (SELECT 1 FROM dupk d WHERE {dup_on}) GROUP BY ALL) "
                f"SELECT {', '.join(f'coalesce(lm.{c}, rm.{c})' for c in ks + cs)}, "
                f"coalesce(lm.__b, rm.__b), coalesce(lm.n, 0) - coalesce(rm.n, 0) "
                f"FROM lm FULL JOIN rm ON "
                + " AND ".join(f"lm.{c} IS NOT DISTINCT FROM rm.{c}" for c in ks + cs)
                + " WHERE coalesce(lm.n, 0) <> coalesce(rm.n, 0)"
            ).fetchall()
            for row in surplus:
                k = tuple(row[:nkey])
                detail = tuple(row[nkey:nkey + len(cs)])
                bucket, delta = int(row[-2]), int(row[-1])
                kind = "removed" if delta > 0 else "added"
                for _ in range(abs(delta)):
                    out.append(DiffItem(kind, k, bucket, detail))
            left_src, right_src = "lu", "ru"
        else:
            left_src, right_src = "lt", "rt"

        sel = ", ".join(ks + cs)
        for kind, a, b in (("removed", left_src, right_src), ("added", right_src, left_src)):
            for row in con.execute(
                f"SELECT {sel}, __b FROM {a} x WHERE NOT EXISTS (SELECT 1 FROM {b} y WHERE "
                + " AND ".join(f"x.{k} = y.{k}" for k in ks) + ")"
            ).fetchall():
                out.append(DiffItem(kind, tuple(row[:nkey]), int(row[-1]), vals(row[:-1], nkey)))
        if cs:
            pred = " OR ".join(f"l.{c} IS DISTINCT FROM r.{c}" for c in cs)
            lr = ", ".join(f"l.{c}, r.{c}" for c in cs)
            for row in con.execute(
                f"SELECT {', '.join('l.' + k for k in ks)}, l.__b, {lr} FROM {left_src} l "
                f"JOIN {right_src} r ON {on} WHERE {pred}"
            ).fetchall():
                cells = []
                for i, name in enumerate(col_names):
                    lv, rv = row[nkey + 1 + 2 * i], row[nkey + 2 + 2 * i]
                    if lv != rv:
                        cells.append((name, lv, rv))
                out.append(DiffItem("changed", tuple(row[:nkey]), int(row[nkey]), tuple(cells)))
        return out
    finally:
        _spill.close(con)


def compare(left: Side, right: Side, key: Sequence[str], *, columns: Sequence[str] | None = None,
            exclude: Sequence[str] = (), options: EngineOptions | None = None,
            _hook=None) -> EngineResult:
    """Compare two sides by key with the bucket-hash engine.

    ``_hook(phase)`` is a test seam called between phases ("scanned", "fetched", "recheck").
    """
    opt = options or EngineOptions()
    key = list(key)
    if not key:
        raise EngineError("the bucket engine needs a key")
    for s in (left, right):
        if not s.supports_compare:
            raise EngineError(f"compare() does not read {s.dialect.name} tables; use lakesift.diff")
    t0 = time.time()
    key_plans, col_plans, only_left, only_right = _plans(left, right, key, columns, exclude)
    strategy = _strategy(opt, left, right, key_plans + col_plans)
    digest = _digest_text(left, right, key_plans + col_plans)
    lsql = _SideSQL(left, key, key_plans, col_plans, left=True, strategy=strategy, digest=digest)
    rsql = _SideSQL(right, key, key_plans, col_plans, left=False, strategy=strategy, digest=digest)
    col_names = [p.name for p in col_plans]

    est = 0
    if opt.buckets:
        nb = int(opt.buckets)
    else:
        est = max(left.estimate_rows(), right.estimate_rows())
        nb = max(1, min(opt.max_buckets, math.ceil(est / max(1, opt.bucket_rows))))

    hook = _hook or (lambda phase: None)
    notes: list[str] = []
    for p in key_plans + col_plans:
        notes.extend(f"{p.name}: {t}" for t in p.notes)

    # -- pass 1: T3 scan, then T4 fetch in the same snapshot ------------------------------------
    for s in (left, right):
        s.begin_pass()
    try:
        ls, rs = _scan_both(lsql, rsql, nb, opt.verify_key_unique, est)
        lb, rb = ls.buckets, rs.buckets
        hook("scanned")
        rows_l = sum(v[0] for v in lb.values())
        rows_r = sum(v[0] for v in rb.values())
        for name, b, dups in (("left", lb, ls.duplicates), ("right", rb, rs.duplicates)):
            nulls = sum(v[3] for v in b.values())
            if nulls:
                raise EngineError(f"{nulls} row(s) on the {name} side have a NULL key; "
                                  "a NULL key cannot be matched")
            if dups and not opt.allow_duplicates:
                raise EngineError(f"{dups} duplicate key row(s) on the {name} side; "
                                  "pass allow_duplicates for a multiset comparison")
        differing = sorted(b for b in set(lb) | set(rb)
                           if lb.get(b, (0, 0, 0))[:3] != rb.get(b, (0, 0, 0))[:3])
        nonempty = len(set(lb) | set(rb))
        same_buckets = nonempty - len(differing)
        diffs: list[DiffItem] = []
        fetch_mode = "none"
        if differing:
            which: list[int] | None = differing
            fetch_mode = "buckets"
            if len(differing) > opt.full_fetch_ratio * max(1, nonempty):
                which, fetch_mode = None, "all"
            store = _store()
            _both(_fetch, (lsql, nb, which, len(key), store, "lt"),
                  (rsql, nb, which, len(key), store, "rt"))
            hook("fetched")
            diffs = _compare_rows(store, len(key), col_names, opt.allow_duplicates)
    finally:
        for s in (left, right):
            s.end_pass()

    # -- recheck: fresh snapshots, only the buckets holding differing keys ---------------------
    do_recheck = opt.recheck if opt.recheck is not None else (left.live or right.live)
    confirmed: list[DiffItem] = []
    transient: list[DiffItem] = []
    pending = diffs
    rechecks = 0
    if do_recheck:
        while pending and rechecks < opt.recheck_rounds:
            hook("recheck")
            if opt.recheck_delay:
                time.sleep(opt.recheck_delay)
            rechecks += 1
            again_buckets = sorted({d.bucket for d in pending})
            for s in (left, right):
                s.begin_pass()
            try:
                store = _store()
                _both(_fetch, (lsql, nb, again_buckets, len(key), store, "lt"),
                      (rsql, nb, again_buckets, len(key), store, "rt"))
            finally:
                for s in (left, right):
                    s.end_pass()
            again = _compare_rows(store, len(key), col_names, opt.allow_duplicates)
            again_ids: dict[tuple, int] = {}
            for d in again:
                again_ids[d.identity] = again_ids.get(d.identity, 0) + 1
            again_keys = {d.key for d in again}
            still: list[DiffItem] = []
            for d in pending:
                if again_ids.get(d.identity, 0) > 0:
                    again_ids[d.identity] -= 1
                    confirmed.append(d)
                elif d.key not in again_keys:
                    transient.append(d)
                else:
                    still.append(d)
            pending = still
        undetermined = pending if rechecks else []
        if not rechecks:
            confirmed = diffs
    else:
        confirmed, undetermined = diffs, []

    if confirmed or only_left or only_right:
        verdict = DIFFERENT
    elif undetermined:
        verdict = UNKNOWN
    else:
        verdict = SAME
    if transient:
        notes.append(f"{len(transient)} difference(s) disappeared on recheck (in flight)")
    t1 = time.time()
    return EngineResult(
        verdict=verdict, key=key, columns=col_plans, only_left_columns=only_left,
        only_right_columns=only_right, rows_left=rows_l, rows_right=rows_r, buckets=nb,
        differing_buckets=len(differing), fetch_mode=fetch_mode, diffs=confirmed,
        transient=transient, undetermined=undetermined, rechecks=rechecks,
        fingerprint=strategy,
        key_uniqueness=("; ".join(f"{s}: {k}" for s, k in (("left", ls.key_check),
                                                           ("right", rs.key_check)))
                        if ls.unique_index or rs.unique_index
                        else "verified on all rows" if opt.verify_key_unique
                        else "checked in the differing buckets only"),
        pinned={"left": left.snapshot, "right": right.snapshot},
        metrics={"left": left.metrics.to_dict(), "right": right.metrics.to_dict()},
        collision_bound=same_buckets * _BUCKET_COLLISION, window=(t0, t1), notes=notes,
    )


@dataclass
class BucketScan:
    """The bucket scan alone: which buckets differ, and the SQL that puts a row in a bucket.

    Used by ``lakesift.diff(engine="bucket")``: rows of buckets whose checksums match are equal
    by the rules (up to a hash collision, see ``collision_bound``), so only the rows of the
    differing buckets need the exact comparison. Every row of a key lands in the same bucket on
    both sides.
    """

    buckets: int
    nonempty: int
    differing: list[int]
    left_bucket_sql: str
    right_bucket_sql: str
    rows_left: int
    rows_right: int
    null_keys: dict[str, int]
    duplicate_keys: dict[str, int]
    fingerprint: str
    seconds: float
    counts_left: dict[int, int] = field(default_factory=dict)  # bucket -> rows
    counts_right: dict[int, int] = field(default_factory=dict)
    # side -> how its duplicate-key check was done, when it was asked for
    key_check: dict[str, str] = field(default_factory=dict)
    # who computed the row fingerprints: "rust", "duckdb", "postgres", ...
    fingerprint_by: dict[str, str] = field(default_factory=dict)
    rust_note: str | None = None  # why DuckDB computed them where the Rust core would have

    def report(self) -> dict[str, Any]:
        """The scan's part of the JSON's "engine" field."""
        out = {"buckets": self.buckets, "differing_buckets": len(self.differing),
               "rows": {"left": self.rows_left, "right": self.rows_right},
               "fingerprint": self.fingerprint, "fingerprint_by": self.fingerprint_by,
               "collision_bound": self.collision_bound}
        if self.key_check:
            out["duplicate_key_check"] = self.key_check
        if self.rust_note:
            out["rust_core"] = f"not used: {self.rust_note}"
        return out

    @property
    def collision_bound(self) -> float:
        return (self.nonempty - len(self.differing)) * _BUCKET_COLLISION


def scan_buckets(left: Side, right: Side, key: Sequence[str], *,
                 columns: Sequence[str] | None = None, exclude: Sequence[str] = (),
                 options: EngineOptions | None = None, own_passes: bool = True) -> BucketScan:
    """Run only the bucket scan (no fetch, no recheck). ``EngineError`` when a column pair cannot
    be fingerprinted by the rules; NULL and duplicate keys are counted, not raised (duplicates only
    when ``options.verify_key_unique``).

    With ``own_passes=False`` the caller has begun a pass on both sides and ends it, so it can
    read the differing buckets in the same snapshot as the scan."""
    opt = options or EngineOptions()
    key = list(key)
    if not key:
        raise EngineError("the bucket engine needs a key")
    t0 = time.time()
    key_plans, col_plans, _, _ = _plans(left, right, key, columns, exclude)
    strategy = _strategy(opt, left, right, key_plans + col_plans)
    digest = _digest_text(left, right, key_plans + col_plans)
    lsql = _SideSQL(left, key, key_plans, col_plans, left=True, strategy=strategy, digest=digest)
    rsql = _SideSQL(right, key, key_plans, col_plans, left=False, strategy=strategy, digest=digest)
    est = 0
    if opt.buckets:
        nb = int(opt.buckets)
    else:
        est = max(left.estimate_rows(), right.estimate_rows())
        nb = max(1, min(opt.max_buckets, math.ceil(est / max(1, opt.bucket_rows))))
    if own_passes:
        for s in (left, right):
            s.begin_pass()
    try:
        ls, rs = _scan_both(lsql, rsql, nb, opt.verify_key_unique, est)
    finally:
        if own_passes:
            for s in (left, right):
                s.end_pass()
    lb, rb = ls.buckets, rs.buckets
    differing = sorted(b for b in set(lb) | set(rb)
                       if lb.get(b, (0, 0, 0))[:3] != rb.get(b, (0, 0, 0))[:3])
    return BucketScan(
        buckets=nb, nonempty=len(set(lb) | set(rb)), differing=differing,
        left_bucket_sql=lsql.bucket_expr(nb), right_bucket_sql=rsql.bucket_expr(nb),
        rows_left=sum(v[0] for v in lb.values()), rows_right=sum(v[0] for v in rb.values()),
        null_keys={"left": sum(v[3] for v in lb.values()), "right": sum(v[3] for v in rb.values())},
        duplicate_keys={"left": ls.duplicates, "right": rs.duplicates},
        fingerprint=strategy, seconds=time.time() - t0,
        counts_left={b: v[0] for b, v in lb.items()}, counts_right={b: v[0] for b, v in rb.items()},
        fingerprint_by={"left": ls.by, "right": rs.by}, rust_note=ls.note or rs.note,
        key_check={"left": ls.key_check, "right": rs.key_check} if opt.verify_key_unique else {},
    )
