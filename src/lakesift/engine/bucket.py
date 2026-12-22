"""Bucket-hash diff engine: T3 bucket checksums, T4 row compare, recheck.

Flow for one table pair:

1. **T3 scan** — one query per side. Rows are spread over ``B`` buckets by a hash of the
   canonical key (no sort order, so collations and text keys do not matter). Per bucket the engine
   gets ``count``, the integer sums of the high and low 32 bits of the first 64 bits of
   ``md5(key fields || row fields)`` and the number of NULL keys. Both sides run concurrently.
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

import math
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Sequence

import duckdb
import pyarrow as pa

from . import normalize as n
from .sides import Side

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
            "pinned": self.pinned,
            "metrics": self.metrics,
            "collision_bound": self.collision_bound,
            "window": {"start": self.window[0], "end": self.window[1]},
            "notes": self.notes,
        }


# ---------------------------------------------------------------------------------------------


class _SideSQL:
    """The SQL one side runs, generated from the column plans."""

    def __init__(self, side: Side, key: Sequence[str], key_plans: Sequence[n.ColumnPlan],
                 col_plans: Sequence[n.ColumnPlan], left: bool) -> None:
        d = side.dialect
        self.side, self.d = side, d

        def canon(plan: n.ColumnPlan) -> str:
            fam = plan.left_family if left else plan.right_family
            mode = plan.left_mode if left else plan.right_mode
            return d.canon(d.quote(plan.name), fam, mode)

        self.key_canon = [canon(p) for p in key_plans]
        self.col_canon = [canon(p) for p in col_plans]
        self.key_text = d.concat([d.field(c) for c in self.key_canon])
        self.row_text = d.concat([d.field(c) for c in self.col_canon])
        self.null_key = " OR ".join(f"{d.quote(k)} IS NULL" for k in key)
        self.fence = " OFFSET 0" if d.name == "postgres" else ""

    def bucket_expr(self, kh: str, buckets: int) -> str:
        return f"({self.d.hex32(kh, 1)} % {int(buckets)})"

    def scan_sql(self, buckets: int, distinct_keys: bool) -> str:
        d, src = self.d, self.side.source_sql()
        l1 = (f"SELECT {self.key_text} AS __ks, {self.row_text} AS __rs, "
              f"CASE WHEN {self.null_key} THEN 1 ELSE 0 END AS __nk FROM {src}{self.fence}")
        l2 = f"SELECT md5(__ks) AS __kh, md5(__ks || __rs) AS __rh, __nk FROM ({l1}) l1{self.fence}"
        l3 = (f"SELECT {self.bucket_expr('__kh', buckets)} AS __b, {d.hex32('__rh', 1)} AS __hi, "
              f"{d.hex32('__rh', 9)} AS __lo, __kh, __nk FROM ({l2}) l2")
        dk = "count(DISTINCT __kh)" if distinct_keys else "count(*)"
        return (f"SELECT __b, count(*), sum(__hi), sum(__lo), {dk}, sum(__nk) "
                f"FROM ({l3}) l3 GROUP BY __b")

    def fetch_sql(self, buckets: int, which: Sequence[int] | None) -> str:
        src = self.side.source_sql()
        cols = [f"{c} AS __k{i}" for i, c in enumerate(self.key_canon)]
        cols += [f"{c} AS __c{i}" for i, c in enumerate(self.col_canon)]
        names = [f"__k{i}" for i in range(len(self.key_canon))]
        names += [f"__c{i}" for i in range(len(self.col_canon))]
        l1 = f"SELECT {', '.join(cols)}, md5({self.key_text}) AS __kh FROM {src}{self.fence}"
        l2 = f"SELECT {', '.join(names)}, {self.bucket_expr('__kh', buckets)} AS __b FROM ({l1}) l1"
        sql = f"SELECT * FROM ({l2}) l2"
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
    fam_l, fam_r = left.dialect.family, right.dialect.family
    key_plans = [n.plan_column(k, fam_l(ltype[k]), fam_r(rtype[k])) for k in key]
    col_plans = [n.plan_column(c, fam_l(ltype[c]), fam_r(rtype[c])) for c in wanted]
    return key_plans, col_plans, only_left, only_right


def _both(fn, left_arg, right_arg):
    """Run ``fn`` for both sides concurrently (each side has its own connection)."""
    with ThreadPoolExecutor(max_workers=2) as pool:
        lf = pool.submit(fn, *left_arg)
        rf = pool.submit(fn, *right_arg)
        return lf.result(), rf.result()


def _scan(sql: _SideSQL, buckets: int, distinct_keys: bool) -> dict[int, tuple[int, int, int, int, int]]:
    rows = sql.side.run(sql.scan_sql(buckets, distinct_keys), scan=True)
    return {int(b): (int(c), int(h), int(l), int(dk), int(nk or 0)) for b, c, h, l, dk, nk in rows}


def _fetch(sql: _SideSQL, buckets: int, which: Sequence[int] | None, width: int) -> pa.Table:
    rows = sql.side.run(sql.fetch_sql(buckets, which), scan=True)
    names = [f"__k{i}" for i in range(width)] + \
        [f"__c{i}" for i in range(len(sql.col_canon))] + ["__b"]
    cols = list(zip(*rows)) if rows else [[] for _ in names]
    arrays = [pa.array(list(c), type=pa.string()) for c in cols[:-1]]
    arrays.append(pa.array([int(b) for b in cols[-1]], type=pa.int64()))
    return pa.Table.from_arrays(arrays, names=names)


def _compare_rows(lt: pa.Table, rt: pa.Table, nkey: int, col_names: Sequence[str],
                  allow_duplicates: bool) -> list[DiffItem]:
    """T4: join the fetched canonical rows by key in a private DuckDB."""
    con = duckdb.connect()
    try:
        con.register("lt", lt)
        con.register("rt", rt)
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
        con.close()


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
    t0 = time.time()
    key_plans, col_plans, only_left, only_right = _plans(left, right, key, columns, exclude)
    lsql = _SideSQL(left, key, key_plans, col_plans, left=True)
    rsql = _SideSQL(right, key, key_plans, col_plans, left=False)
    col_names = [p.name for p in col_plans]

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
        lb, rb = _both(_scan, (lsql, nb, opt.verify_key_unique), (rsql, nb, opt.verify_key_unique))
        hook("scanned")
        rows_l = sum(v[0] for v in lb.values())
        rows_r = sum(v[0] for v in rb.values())
        for name, b in (("left", lb), ("right", rb)):
            nulls = sum(v[4] for v in b.values())
            if nulls:
                raise EngineError(f"{nulls} row(s) on the {name} side have a NULL key; "
                                  "a NULL key cannot be matched")
            dups = sum(v[0] - v[3] for v in b.values())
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
            lt, rt = _both(_fetch, (lsql, nb, which, len(key)), (rsql, nb, which, len(key)))
            hook("fetched")
            diffs = _compare_rows(lt, rt, len(key), col_names, opt.allow_duplicates)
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
                lt, rt = _both(_fetch, (lsql, nb, again_buckets, len(key)),
                               (rsql, nb, again_buckets, len(key)))
            finally:
                for s in (left, right):
                    s.end_pass()
            again = _compare_rows(lt, rt, len(key), col_names, opt.allow_duplicates)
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
        key_uniqueness=("verified on all rows" if opt.verify_key_unique
                        else "checked in the differing buckets only"),
        pinned={"left": left.snapshot, "right": right.snapshot},
        metrics={"left": left.metrics.to_dict(), "right": right.metrics.to_dict()},
        collision_bound=same_buckets * 2.0 ** -64, window=(t0, t1), notes=notes,
    )
