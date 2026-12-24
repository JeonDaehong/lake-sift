"""Random tables compared three ways: the DuckDB SQL engine, the bucket engine and a plain
Python answer (lakesift.rules.equal).

Each seed builds a pair of synthetic tables from awkward values: integers next to 2**53
against doubles, UBIGINT above 2**63, HUGEINT, decimals with more digits than a float holds,
-0.0, NaN, NULL and empty strings, the string 'N', dates before 1582, a DATE against
TIMESTAMPs at and after midnight, microseconds against nanoseconds, NFC/NFD spellings. The
key type pair is drawn per seed too. Both engines must report exactly the added and removed
keys and the changed cells that the Python answer finds. CI runs a few seeds; for more, set
LAKESIFT_ORACLE3_SEEDS (e.g. 2000).
"""

from __future__ import annotations

import datetime as dt
import math
import os
import random
import struct
import unicodedata
from decimal import Decimal

import duckdb
import pytest

from lakesift import diff, rules
from lakesift.engine import DuckDBSide, EngineOptions, compare
from lakesift.engine import normalize as n
from lakesift.engine.dialects import DuckDBDialect

SEEDS = int(os.environ.get("LAKESIFT_ORACLE3_SEEDS", "6"))
P53 = 2**53
NAN = math.nan
CAFE = "caf\u00e9"
CAFE_NFD = unicodedata.normalize("NFD", CAFE)
EPOCH = dt.datetime(1970, 1, 1)
UTC = dt.timezone.utc


def f32(v: float) -> float:
    return struct.unpack("f", struct.pack("f", v))[0]


def us_of(t: dt.datetime) -> int:
    t = t.astimezone(UTC).replace(tzinfo=None) if t.tzinfo else t
    d = t - EPOCH
    return (d.days * 86_400 + d.seconds) * 10**6 + d.microseconds


def literal(v, t: str) -> str:
    """SQL for value ``v`` of DuckDB type ``t``, built without going through a double."""
    u = t.upper()
    if v is None:
        return f"CAST(NULL AS {t})"
    if u in ("DOUBLE", "FLOAT"):
        return f"CAST('{repr(v)}' AS {t})"
    if u == "BOOLEAN":
        return "true" if v else "false"
    if u == "VARCHAR":
        return "'" + v.replace("'", "''") + "'"
    if u == "DATE":
        return f"CAST('{v.isoformat()}' AS DATE)"
    if u == "TIMESTAMP":
        return f"make_timestamp(CAST({us_of(v)} AS BIGINT))"
    if u == "TIMESTAMPTZ":
        return f"CAST(make_timestamp(CAST({us_of(v)} AS BIGINT)) AS TIMESTAMPTZ)"
    if u == "TIMESTAMP_NS":
        return f"make_timestamp_ns(CAST({v} AS BIGINT))"
    if isinstance(v, Decimal):
        return f"CAST('{v:f}' AS {t})"
    return f"CAST('{v}' AS {t})"


def rule_type(t: str) -> str:
    return "TIMESTAMP WITH TIME ZONE" if t.upper() == "TIMESTAMPTZ" else t.upper()


D = Decimal
T0 = dt.datetime(2024, 1, 1)
NS0 = us_of(T0) * 1000
OLD = dt.datetime(1500, 3, 1)

# column -> (left type, right type, left pool, right pool)
COLUMNS = {
    "i_d": ("BIGINT", "DOUBLE", [P53 - 1, P53, P53 + 1, P53 + 2, -(P53 + 1), 0, 3, None],
            [float(P53), float(P53 + 2), 3.0, -0.0, NAN, 0.5, None]),
    "dec_d": ("DECIMAL(20,18)", "DOUBLE",
              [D("0.1"), D("0.100000000000000006"), D("1.5"), D("-0"), D("0.3"), None],
              [0.1, 0.1 + 2**-56, 1.5, 0.0, 0.1 + 0.2, NAN, None]),
    "dec_r": ("DECIMAL(10,9)", "FLOAT", [D("0.100000000"), D("0.100000001"), D("1.5"), D("1.100000024"), None],
              [f32(0.1), 1.5, f32(1.1), 0.0, None]),
    "dec_dec": ("DECIMAL(10,2)", "DECIMAL(5,1)", [D("2.50"), D("2.55"), D("-0.00"), D("1234.50"), None],
                [D("2.5"), D("2.6"), D("0.0"), D("1234.5"), None]),
    "u_d": ("UBIGINT", "DOUBLE", [2**63, 2**63 + 1, 2**64 - 1, 0, 2**53, None],
            [float(2**63), float(2**64), 0.0, float(2**53), None]),
    "h": ("HUGEINT", "HUGEINT", [2**127 - 1, -(2**127), 0, 2**100, None],
          [2**127 - 1, -(2**127), 0, 2**100 + 1, None]),
    "f": ("DOUBLE", "DOUBLE", [0.0, -0.0, NAN, math.inf, -math.inf, 1.5, None],
          [0.0, -0.0, NAN, math.inf, -math.inf, 1.5, None]),
    "d_ts": ("DATE", "TIMESTAMP", [dt.date(2024, 1, 1), dt.date(1500, 3, 1), dt.date(1969, 12, 31), None],
             [T0, T0 + dt.timedelta(microseconds=1), OLD, dt.datetime(1969, 12, 31), None]),
    "ts_ns": ("TIMESTAMP", "TIMESTAMP_NS", [T0, T0 + dt.timedelta(microseconds=1),
                                            dt.datetime(1969, 12, 31, 23, 59, 59, 999999), None],
              [NS0, NS0 + 1, NS0 + 1000, -1000, -1, None]),
    "tz_ns": ("TIMESTAMPTZ", "TIMESTAMP_NS", [T0.replace(tzinfo=UTC), None],
              [NS0, NS0 + 1, None]),
    "ts_tz": ("TIMESTAMP", "TIMESTAMPTZ", [T0, OLD, None],
              [T0.replace(tzinfo=UTC), OLD.replace(tzinfo=UTC), None]),
    "s": ("VARCHAR", "VARCHAR", ["", None, CAFE, CAFE_NFD, "a", "N", "'", ",", "a,b"],
          ["", None, CAFE, CAFE_NFD, "a", "N", "'", ",", "a,b"]),
    "dd": ("DATE", "DATE", [dt.date(1500, 1, 1), dt.date(1500, 1, 10), dt.date(1582, 10, 4),
                            dt.date(1582, 10, 15), dt.date(1, 1, 1), None],
           [dt.date(1500, 1, 1), dt.date(1500, 1, 10), dt.date(1582, 10, 4), dt.date(1582, 10, 15),
            dt.date(1, 1, 1), None]),
    "b": ("BOOLEAN", "BOOLEAN", [True, False, None], [True, False, None]),
}

# key type pairs and their pools (NULL keys and duplicate keys are tested elsewhere)
KEYS = [
    ("INTEGER", "BIGINT", list(range(-3, 30)), list(range(-3, 30))),
    ("BIGINT", "DOUBLE", [P53 + d for d in range(-3, 4)] + [-(P53 + 1), 0, 5],
     [float(P53 + d) for d in range(-3, 4)] + [0.0, 5.0, 0.5, NAN]),
    ("VARCHAR", "VARCHAR", ["", CAFE, CAFE_NFD, "N", "a", "A", "'", "a,b", "a'b"],
     ["", CAFE, CAFE_NFD, "N", "a", "A", "'", "a,b", "a'b"]),
    ("DATE", "TIMESTAMP", [dt.date(2024, 1, d) for d in range(1, 9)] + [dt.date(1500, 3, 1)],
     [dt.datetime(2024, 1, d) for d in range(1, 9)] + [dt.datetime(2024, 1, 2, 0, 0, 0, 1), OLD]),
    ("DECIMAL(20,18)", "DOUBLE", [D("0.1"), D("0.100000000000000006"), D("1.5"), D("2"), D("0.3")],
     [0.1, 1.5, 2.0, 0.1 + 0.2, 0.3, NAN]),
    ("UBIGINT", "UBIGINT", [2**63 + d for d in range(6)] + [2**64 - 1, 0],
     [2**63 + d for d in range(6)] + [2**64 - 1, 0]),
    ("HUGEINT", "HUGEINT", [2**127 - 1, -(2**127), 2**100, 2**100 + 1, 0],
     [2**127 - 1, -(2**127), 2**100, 2**100 + 1, 0]),
    ("TIMESTAMP", "TIMESTAMP_NS", [T0 + dt.timedelta(microseconds=d) for d in range(6)],
     [NS0 + d for d in (0, 1, 1000, 2000, 2001, 5000)]),
    ("DOUBLE", "DOUBLE", [0.0, -0.0, NAN, 1.5, math.inf, -1.5], [0.0, -0.0, NAN, 1.5, math.inf, -1.5]),
]


def eq(a, b, ta, tb) -> bool:
    return rules.equal(a, b, rule_type(ta), rule_type(tb))


def _unique(values, t):
    out = []
    for v in values:
        if not any(eq(v, w, t, t) for w in out):
            out.append(v)
    return out


def _tables(seed: int):
    rng = random.Random(seed)
    lkt, rkt, lpool, rpool = KEYS[seed % len(KEYS)]
    cols = rng.sample(sorted(COLUMNS), rng.randint(1, len(COLUMNS)))
    lkeys = _unique(rng.sample(lpool, rng.randint(1, len(lpool))), lkt)
    rkeys = _unique(rng.sample(rpool, rng.randint(1, len(rpool))), rkt)
    left = [{"k": k, **{c: rng.choice(COLUMNS[c][2]) for c in cols}} for k in lkeys]
    right = []
    for k in rkeys:
        mate = next((r for r in left if eq(r["k"], k, lkt, rkt)), None)
        row = {"k": k}
        for c in cols:
            lt, rt, _, rp = COLUMNS[c]
            same = [v for v in rp if mate is not None and eq(mate[c], v, lt, rt)]
            row[c] = rng.choice(same) if same and rng.random() < 0.6 else rng.choice(rp)
        right.append(row)
    return (lkt, rkt), cols, left, right


def _sql(rows, cols, key_type, side):
    names = ["k"] + cols
    types = [key_type] + [COLUMNS[c][side] for c in cols]
    if not rows:
        first = ", ".join(f"{literal(None, t)} AS {nm}" for nm, t in zip(names, types))
        return f"SELECT {first} WHERE false"
    body = ", ".join("(" + ", ".join(literal(r[nm], t) for nm, t in zip(names, types)) + ")"
                     for r in rows)
    return f"SELECT * FROM (VALUES {body}) t({', '.join(names)})"


def _expected(keys, cols, left, right):
    lkt, rkt = keys
    removed, added, cells = set(), set(), set()
    for i, lr in enumerate(left):
        j = next((j for j, rr in enumerate(right) if eq(lr["k"], rr["k"], lkt, rkt)), None)
        if j is None:
            removed.add(i)
            continue
        for c in cols:
            lt, rt, _, _ = COLUMNS[c]
            if not eq(lr[c], right[j][c], lt, rt):
                cells.add((i, c))
    for j, rr in enumerate(right):
        if not any(eq(lr["k"], rr["k"], lkt, rkt) for lr in left):
            added.add(j)
    return removed, added, cells


class _Query:
    def __init__(self, sql: str) -> None:
        self.sql = sql

    def to_relation(self, con, *, columns=None):
        rel = con.from_query(self.sql)
        return rel if columns is None else rel.project(", ".join(f'"{c}"' for c in columns))


def _index(con, rows, sql_of_value, key_type):
    """value as a side reports it -> row index (a list of pairs: floats are not hashable keys)."""
    out = []
    for i, r in enumerate(rows):
        out.append((con.execute(f"SELECT {sql_of_value(literal(r['k'], key_type))}").fetchall()[0][0], i))
    return out


def _find(pairs, v):
    for w, i in pairs:
        if w == v or (isinstance(v, float) and isinstance(w, float) and math.isnan(v) and math.isnan(w)):
            return i
    raise AssertionError(f"reported key not found: {v!r}")


def _core_display(t):
    if t.upper() == "TIMESTAMP_NS":
        return lambda e: f"CAST({e} AS VARCHAR)"
    return lambda e: e


def _core(keys, cols, left, right, lsql, rsql, con):
    lkt, rkt = keys
    li = _index(con, left, _core_display(lkt), lkt)
    ri = _index(con, right, _core_display(rkt), rkt)
    with diff(_Query(lsql), _Query(rsql), key=["k"]) as res:
        removed = {_find(li, r["k"]) for r in res.removed}
        added = {_find(ri, r["k"]) for r in res.added}
        cells = {(_find(li, c.key["k"]), c.column) for c in res.changed_cells}
    return removed, added, cells


def _engine(keys, cols, left, right, lsql, rsql, con, fingerprint):
    lkt, rkt = keys
    d = DuckDBDialect()
    plan = n.plan_column("k", n.family_of(rule_type(lkt)), n.family_of(rule_type(rkt)),
                         rule_type(lkt), rule_type(rkt), key=True)
    li = _index(con, left, lambda e: d.canon(e, plan.left_family, plan.left_mode, plan.left_type), lkt)
    ri = _index(con, right, lambda e: d.canon(e, plan.right_family, plan.right_mode, plan.right_type), rkt)
    con.execute(f"CREATE OR REPLACE TABLE l AS {lsql}")
    con.execute(f"CREATE OR REPLACE TABLE r AS {rsql}")
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["k"],
                  options=EngineOptions(recheck=False, fingerprint=fingerprint, buckets=4))
    removed = {_find(li, x.key[0]) for x in res.diffs if x.kind == "removed"}
    added = {_find(ri, x.key[0]) for x in res.diffs if x.kind == "added"}
    cells = {(_find(li, x.key[0]), c) for x in res.diffs if x.kind == "changed" for c, _, _ in x.detail}
    same = not (removed or added or cells)
    assert (res.verdict == "same") == same
    return removed, added, cells


@pytest.mark.parametrize("seed", range(SEEDS * len(KEYS)))
def test_three_way(seed):
    keys, cols, left, right = _tables(seed)
    lsql = _sql(left, cols, keys[0], 0)
    rsql = _sql(right, cols, keys[1], 1)
    want = _expected(keys, cols, left, right)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    got = {"core": _core(keys, cols, left, right, lsql, rsql, con)}
    for fp in ("auto", "portable"):
        got[f"engine/{fp}"] = _engine(keys, cols, left, right, lsql, rsql, con, fp)
    for name, (removed, added, cells) in got.items():
        assert want[2] - cells == set(), f"{name}: reported equal, but the values differ"
        assert (removed, added) == want[:2], f"{name}: wrong added/removed keys"
        assert cells - want[2] == set(), f"{name}: reported changed, but the values are equal"
