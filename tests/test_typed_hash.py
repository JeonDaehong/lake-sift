"""The typed row fingerprint: two DuckDB sides whose column types differ.

pair_args() must give two values equal hash arguments exactly when lakesift.rules calls them equal.
Here that is checked against the plain Python statement of the rules (rules.equal), for every pair
of types with a typed form, on awkward values (ties, limits, neighbours of the float nearest to a
decimal) and on random ones. LAKESIFT_TYPED_SEEDS raises the number of random rounds.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import random
from decimal import Decimal
from fractions import Fraction

import duckdb
import pytest
from typer.testing import CliRunner

from lakesift import rules
from lakesift.cli import app
from lakesift.engine import (DIFFERENT, SAME, DuckDBSide, EngineError, EngineOptions, bucket,
                             compare, scan_buckets)
from lakesift.engine import normalize as n
from lakesift.engine.dialects import DuckDBDialect
from lakesift.engine.typed_hash import pair_args

ROUNDS = int(os.environ.get("LAKESIFT_TYPED_SEEDS", "2"))
D = DuckDBDialect()
EPOCH = dt.datetime(1970, 1, 1)

INTS = {"TINYINT": (-(2**7), 2**7 - 1), "UTINYINT": (0, 2**8 - 1),
        "SMALLINT": (-(2**15), 2**15 - 1), "USMALLINT": (0, 2**16 - 1),
        "INTEGER": (-(2**31), 2**31 - 1), "UINTEGER": (0, 2**32 - 1),
        "BIGINT": (-(2**63), 2**63 - 1), "UBIGINT": (0, 2**64 - 1),
        "HUGEINT": (-(2**127), 2**127 - 1), "UHUGEINT": (0, 2**128 - 1)}
DECIMALS = ["DECIMAL(4,1)", "DECIMAL(5,5)", "DECIMAL(9,2)", "DECIMAL(15,0)", "DECIMAL(16,1)",
            "DECIMAL(17,2)", "DECIMAL(18,4)", "DECIMAL(18,18)", "DECIMAL(19,0)", "DECIMAL(20,18)",
            "DECIMAL(28,10)", "DECIMAL(38,0)", "DECIMAL(38,2)", "DECIMAL(38,20)", "DECIMAL(38,38)"]
FLOATS = ["FLOAT", "DOUBLE"]
TIMES = ["DATE", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP", "TIMESTAMP_NS",
         "TIMESTAMP WITH TIME ZONE"]
EXACT = [*INTS, *DECIMALS]
PAIRS = ([(e, f) for e in EXACT for f in FLOATS] + [("FLOAT", "DOUBLE")]
         + [(a, b) for i, a in enumerate(EXACT) for b in EXACT[i + 1:]]
         + [(a, b) for i, a in enumerate(TIMES) for b in TIMES[i + 1:]])


def _limits(t: str) -> tuple[int, int, int]:
    """Smallest and largest value of an exact type in units of its last place, and its scale."""
    if t in INTS:
        return (*INTS[t], 0)
    p, s = (int(x) for x in t[8:-1].split(","))
    return -(10**p) + 1, 10**p - 1, s


def _units(q: Fraction, s: int) -> int:
    return math.floor(q * 10**s)


def _exact_values(t: str, rng: random.Random, near: list[float], count: int) -> list:
    """Awkward and random values of an exact type; ``near``: floats to take the neighbours of."""
    lo, hi, s = _limits(t)
    units = {0, 1, -1, lo, lo + 1, hi, hi - 1, 5, 25, 10**s, 2 * 10**s, -(10**s)}
    for e in (21, 22, 23, 24, 50, 51, 52, 53, 54, 63, 64):
        units |= {g * 2**e + k for g in (1, -1) for k in (-2, -1, 0, 1, 2)}
        units |= {g * 2**e * 10**s + k for g in (1, -1) for k in (-1, 0, 1)}
    for f in near:
        if math.isfinite(f):
            u = _units(Fraction(f), s)
            units |= {u - 1, u, u + 1, u + 2}
    for _ in range(count):
        units.add(rng.choice((1, -1)) * rng.randrange(10 ** rng.randint(1, len(str(hi)))))
    return [_exact(u, s, t) for u in sorted(units) if lo <= u <= hi]


def _exact(u: int, s: int, t: str):
    return u if t in INTS else Decimal(u).scaleb(-s, context=rules._CTX)


def _float_values(ft: str, t: str, rng: random.Random, count: int) -> list[float]:
    """Floats of type ``ft`` around the values of the exact type ``t``."""
    lo, hi, s = _limits(t)
    out = {0.0, -0.0, 0.1, 0.5, 1.0, 1.5, 2.5, 0.125, 0.375, 5e-324, 1e-45, 1e300, -1e300, 3e38,
           1.7976931348623157e308, math.inf, -math.inf}
    near = [lo, hi, hi + 1, lo - 1] + [g * 2**e + k for e in (21, 22, 23, 24, 50, 51, 52, 53, 63, 64)
                                       for g in (1, -1) for k in (-1, 0, 1)]
    near += [rng.choice((1, -1)) * rng.randrange(10 ** rng.randint(1, len(str(hi))))
             for _ in range(count)]
    for u in near:
        q = Fraction(u, 10**s)
        out |= {float(q), math.nextafter(float(q), math.inf), math.nextafter(float(q), -math.inf)}
        # exactly between two values of the scale, where printf and DECIMAL round differently
        half = Fraction(2 * _units(q, 0) + 1, 2 ** (s + 1))
        out.add(float(half))
        out.add(float(Fraction(2 * u + 1, 2 * 10**s)))
    if ft == "FLOAT":
        out = {rules.nearest_float32(Fraction(f)) if math.isfinite(f) else f for f in out} - {None}
    return sorted(out) + [math.nan]


def _time_values(t: str, rng: random.Random) -> list:
    base = [EPOCH, dt.datetime(1500, 3, 1), dt.datetime(1, 1, 1), dt.datetime(9999, 12, 31),
            dt.datetime(2024, 2, 29), dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
            dt.datetime(1970, 1, 1, 0, 0, 0, 1), dt.datetime(1970, 1, 1, 0, 0, 1),
            dt.datetime(1970, 1, 1, 0, 0, 0, 1000), dt.datetime(2262, 4, 11),
            dt.datetime(2262, 4, 12), dt.datetime(1677, 9, 22), dt.datetime(1677, 9, 21)]
    base += [EPOCH + dt.timedelta(days=rng.randint(-10**5, 10**5),
                                  microseconds=rng.choice((0, 0, 1, 10**3, 10**6)))
             for _ in range(10)]
    if t == "TIMESTAMP_NS":
        ns = [rules._instant_ns(v, "TIMESTAMP") for v in base]
        return [v + k for v in ns for k in (-1, 0, 1, 999) if abs(v) + 999 < 2**63]
    cut = {"TIMESTAMP_S": 10**6, "TIMESTAMP_MS": 10**3}.get(t, 1)
    if t == "DATE":
        return sorted({v.date() for v in base})
    out = sorted({v - dt.timedelta(microseconds=v.microsecond % cut) for v in base})
    return [v.replace(tzinfo=dt.timezone.utc) for v in out] if t.endswith("ZONE") else out


def _literal(v, t: str) -> str:
    if v is None:
        return f"CAST(NULL AS {t})"
    if t in FLOATS:
        return f"CAST('{v!r}' AS {t})"
    if t == "TIMESTAMP_NS":
        return f"make_timestamp_ns(CAST({v} AS BIGINT))"
    if t == "DATE":
        return f"DATE '{v.isoformat()}'"
    if t in TIMES:
        us = rules._instant_ns(v, t) // 1000
        return f"CAST(make_timestamp(CAST({us} AS BIGINT)) AS {t})"
    return f"CAST('{v:f}' AS {t})" if isinstance(v, Decimal) else f"CAST('{v}' AS {t})"


def _connect():
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET threads = 2")
    return con


def _table(con, name: str, t: str, values: list) -> None:
    con.execute(f"CREATE OR REPLACE TABLE {name} (i INTEGER, v {t})")
    for at in range(0, len(values), 500):
        con.execute(f"INSERT INTO {name} VALUES " + ", ".join(
            f"({at + i}, {_literal(v, t)})" for i, v in enumerate(values[at:at + 500])))


def _plan(lt: str, rt: str) -> n.ColumnPlan:
    return n.plan_column("v", n.family_of(lt), n.family_of(rt), lt, rt)


def _values(lt: str, rt: str, seed) -> tuple[list, list]:
    if lt == "DOUBLE":
        return _values(rt, lt, seed)[::-1]
    rng = random.Random(f"{lt} {rt} {seed}")
    if lt in TIMES:
        return _time_values(lt, rng) + [None], _time_values(rt, rng) + [None]
    if lt == "FLOAT":
        fs = _float_values("FLOAT", "DECIMAL(9,2)", rng, 40)
        return fs + [None], fs + _float_values("DOUBLE", "DECIMAL(9,2)", rng, 40) + [None]
    if rt in FLOATS:
        fs = _float_values(rt, lt, rng, 60)
        return _exact_values(lt, rng, fs, 60) + [None], fs + [None]
    a = _exact_values(lt, rng, [], 40)
    b = _exact_values(rt, rng, [float(x) for x in rng.sample(a, min(40, len(a)))], 40)
    lo, hi, s = _limits(rt)
    b += [_exact(int(Fraction(x) * 10**s), s, rt) for x in a
          if (Fraction(x) * 10**s).denominator == 1 and lo <= Fraction(x) * 10**s <= hi]
    return a + [None], sorted(set(b)) + [None]


def _key(v, t: str):
    """rules.equal as a dictionary key: one exact number line, or one time line."""
    if v is None:
        return None
    return rules._instant_ns(v, t) if t in TIMES else rules._number(v, t)


def _equal_pairs(left: list, right: list, lt: str, rt: str) -> set[tuple[int, int]]:
    """Index pairs of the equal values. Only candidates that can be equal go to rules.equal."""
    at: dict = {}
    for j, b in enumerate(right):
        at.setdefault(_key(b, rt), []).append(j)
    out = set()
    for i, a in enumerate(left):
        k = _key(a, lt)
        if a is not None and rt in FLOATS and lt not in FLOATS:
            near = rules.to_float(a, rt)
            k = None if near is None else Fraction(near)
            if near is None:
                continue
        out |= {(i, j) for j in at.get(k, ()) if rules.equal(a, right[j], lt, rt)}
    return out


def _hash_pairs(con, plan: n.ColumnPlan) -> set[tuple[int, int]]:
    left, right = pair_args(D, plan)
    return set(con.execute(
        f"SELECT a.i, b.i FROM (SELECT i, {D.row_hash(left, 0)} AS h FROM l) a "
        f"JOIN (SELECT i, {D.row_hash(right, 0)} AS h FROM r) b USING (h)").fetchall())


def _check(lt: str, rt: str, seed) -> int:
    con = _connect()
    left, right = _values(lt, rt, seed)
    _table(con, "l", lt, left)
    _table(con, "r", rt, right)
    want = _equal_pairs(left, right, lt, rt)
    got = _hash_pairs(con, _plan(lt, rt))
    def show(pairs):
        return [(left[i], right[j]) for i, j in sorted(pairs)[:5]]
    assert not got - want, f"different values share a hash: {show(got - want)}"
    assert not want - got, f"equal values have different hashes: {show(want - got)}"
    # the mirrored pair uses the same forms with the sides exchanged
    a, b = pair_args(D, _plan(lt, rt))
    assert pair_args(D, _plan(rt, lt)) == (b, a)
    return len(want)


@pytest.mark.parametrize("lt,rt", PAIRS, ids=[f"{a}-{b}".replace(" ", "_") for a, b in PAIRS])
def test_equal_hash_means_equal_value(lt, rt):
    for seed in range(ROUNDS):
        assert _check(lt, rt, seed) > 1  # NULL and at least one more


def test_candidates_of_the_reference_answer_are_complete():
    """_equal_pairs looks only at candidates; on small pools compare it with every pair."""
    for lt, rt in PAIRS[::17]:
        left, right = _values(lt, rt, "all")
        rng = random.Random(0)
        left = rng.sample(left, min(60, len(left)))
        right = rng.sample(right, min(60, len(right)))
        assert _equal_pairs(left, right, lt, rt) == {
            (i, j) for i, a in enumerate(left) for j, b in enumerate(right)
            if rules.equal(a, b, lt, rt)}


@pytest.mark.parametrize("lt,rt", [("DATE", "TIMESTAMP"), ("DATE", "TIMESTAMP_NS"),
                                   ("TIMESTAMP", "TIMESTAMP_NS"),
                                   ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE")])
def test_infinite_and_out_of_range_times(lt, rt):
    """Values Python cannot hold: the bucket hash follows the comparison DuckDB makes."""
    con = _connect()
    vals = ["'infinity'", "'-infinity'", "'1970-01-01'", "'2024-01-01'", "NULL"]
    wide = [*vals, "'290000-01-01'", "'5000000-01-01'" if lt == "DATE" else "'200000-01-01'"]
    # the first five of each side are the same values; NULL is not infinity
    for name, t, vs in (("l", lt, wide), ("r", rt, vals)):
        con.execute(f"CREATE TABLE {name} AS SELECT CAST(i AS INTEGER) AS i, CAST(v AS {t}) AS v "
                    f"FROM (VALUES {', '.join(f'({i}, {v})' for i, v in enumerate(vs))}) t(i, v)")
    got = _hash_pairs(con, _plan(lt, rt))
    assert got == {(i, i) for i in range(5)}
    for fingerprint in ("typed", "portable"):
        for i in range(len(wide)):
            for j in range(5):
                con.execute(f"CREATE OR REPLACE TABLE a AS SELECT 1 AS id, v FROM l WHERE i = {i}")
                con.execute(f"CREATE OR REPLACE TABLE b AS SELECT 1 AS id, v FROM r WHERE i = {j}")
                res = compare(DuckDBSide(con, "a"), DuckDBSide(con, "b"), ["id"],
                              options=EngineOptions(recheck=False, fingerprint=fingerprint))
                assert (res.verdict == SAME) == (i == j), (fingerprint, wide[i], vals[j])


SAMPLE = [("DECIMAL(28,10)", "DOUBLE"), ("DOUBLE", "DECIMAL(17,2)"), ("BIGINT", "DOUBLE"),
          ("UBIGINT", "FLOAT"), ("DECIMAL(9,2)", "FLOAT"), ("INTEGER", "BIGINT"),
          ("HUGEINT", "DECIMAL(38,2)"), ("DECIMAL(9,2)", "DECIMAL(18,4)"), ("DATE", "TIMESTAMP"),
          ("DECIMAL(4,1)", "DECIMAL(5,5)"), ("DECIMAL(18,18)", "DOUBLE"),
          ("TIMESTAMP_NS", "TIMESTAMP"), ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE")]


def _own(x, lt: str, rt: str):
    """The value of type ``rt`` that equals ``x``, or None."""
    if lt in TIMES:
        ns = rules._instant_ns(x, lt)
        if rt == "TIMESTAMP_NS":
            return ns if abs(ns) < 2**63 else None
        v = EPOCH + dt.timedelta(microseconds=ns // 1000)
        v = v.replace(tzinfo=dt.timezone.utc) if rt.endswith("ZONE") else v
        v = v.date() if rt == "DATE" else v
    elif rt in FLOATS:
        v = rules.to_float(x, rt)
    else:
        q = Fraction(x) if isinstance(x, (int, Decimal)) or math.isfinite(x) else None
        if q is None:
            return None
        lo, hi, s = _limits(rt)
        u = round(q * 10**s)
        v = _exact(u, s, rt) if lo <= u <= hi else None
    return v if v is not None and rules.equal(x, v, lt, rt) else None


@pytest.mark.parametrize("fingerprint", ["typed", "portable"])
@pytest.mark.parametrize("role", ["value", "key"])
@pytest.mark.parametrize("lt,rt", SAMPLE, ids=[f"{a}-{b}".replace(" ", "_") for a, b in SAMPLE])
def test_whole_comparison_on_random_tables(lt, rt, role, fingerprint):
    """Through the engine: the same table is "same", and one changed value is found, whichever
    column it is in. A key's bucket must be the same on both sides or equal keys look missing."""
    con = _connect()
    rng = random.Random(f"{lt}{rt}{role}")
    left, _ = _values(lt, rt, "engine")
    pairs = [(a, b) for a in left if a is not None for b in [_own(a, lt, rt)] if b is not None]
    pairs = list({_key(b, rt): (a, b) for a, b in pairs}.values())  # distinct keys
    pairs = list({_key(a, lt): (a, b) for a, b in pairs}.values())
    rng.shuffle(pairs)
    pairs = pairs[:200]
    assert len(pairs) > 5
    opt = EngineOptions(buckets=16, recheck=False, verify_key_unique=True, fingerprint=fingerprint)

    def run(ls, rs):
        _table(con, "l", lt, ls)
        _table(con, "r", rt, rs)
        key = "i"
        if role == "key":
            for t in ("l", "r"):
                con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT v AS k, "
                            f"hash(i) AS w, i FROM {t}")
            key = "k"
        return compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), [key], options=opt)

    ls, rs = [a for a, _ in pairs], [b for _, b in pairs]
    res = run(ls, rs)
    assert (res.verdict, res.fingerprint) == (SAME, fingerprint)
    if role == "value":
        i, j = rng.sample(range(len(pairs)), 2)
        rs[i], rs[j] = rs[j], rs[i]
    else:
        rs[0], rs[1] = rs[1], rs[0]  # the two keys trade their rows
    assert run(ls, rs).verdict == DIFFERENT


def test_mixed_columns_keep_their_places():
    """Values trading places between columns or rows change the sum, NULL and marker items too."""
    con = _connect()
    con.execute("CREATE TABLE l AS SELECT * FROM (VALUES "
                "(1, 1.50::DECIMAL(28,10), NULL::DECIMAL(28,10), 7::BIGINT, 'x'), "
                "(2, NULL, 1.50, 8, NULL), (3, 900000000000000.5, 2, NULL, '')) t(id, a, b, c, s)")
    base = ("SELECT id, a::DOUBLE AS a, b::DOUBLE AS b, c::DOUBLE AS c, s FROM l")
    opt = EngineOptions(buckets=1, recheck=False)

    def verdict(sql):
        con.execute(f"CREATE OR REPLACE TABLE r AS {sql}")
        res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opt)
        assert res.fingerprint == "typed"
        return res.verdict

    assert verdict(base) == SAME
    for change in ("b AS a, a AS b", "coalesce(a, 0) AS a", "nullif(a, 1.5) AS a",
                   "nullif(c, 7) AS c", "coalesce(s, '') AS s", "nullif(s, '') AS s", "a + 1 AS a"):
        assert verdict(f"SELECT * REPLACE ({change}) FROM ({base})") == DIFFERENT, change


def test_typed_fingerprint_needs_duckdb_and_can_be_asked_for():
    con = _connect()
    con.execute("CREATE TABLE l AS SELECT 1 AS id, 1.5::DOUBLE AS v")
    l, r = DuckDBSide(con, "l"), DuckDBSide(con, "l")
    opt = EngineOptions(recheck=False, fingerprint="typed")
    assert compare(l, r, ["id"], options=opt).verdict == SAME  # allowed with equal types too
    r.dialect = type("Other", (DuckDBDialect,), {"name": "other", "supports_typed": False})()
    with pytest.raises(EngineError, match="typed fingerprint"):
        scan_buckets(l, r, ["id"], options=opt)


# -- the duplicate check in parts ----------------------------------------------------------------

def test_key_parts():
    mib = 2**20
    assert bucket._key_parts(10**9, None) == 1  # unknown memory: as before
    assert bucket._key_parts(0, mib) == 1
    assert bucket._key_parts(mib // 32, mib) == 1
    assert bucket._key_parts(mib // 32 + 1, mib) == 3
    assert bucket._key_parts(10**12, mib) == bucket._MAX_KEY_PARTS


def test_memory_limit_is_read_from_duckdb():
    con = _connect()
    side = DuckDBSide(con, "x")
    for text, want in (("512MB", 512e6), ("2GB", 2e9), ("300KB", 3e5), ("3TB", 3e12)):
        con.execute(f"SET memory_limit = '{text}'")
        assert side.memory_limit() == pytest.approx(want, rel=0.06)


@pytest.mark.parametrize("types", [("BIGINT", "BIGINT"), ("BIGINT", "INTEGER"),
                                   ("VARCHAR", "VARCHAR"), ("DECIMAL(28,10)", "DECIMAL(18,2)")])
def test_duplicates_are_found_in_parts(types, monkeypatch):
    """Split or not, the check gives the same counts, and none is lost at a part's edge."""
    con = _connect()
    lt, rt = types
    con.execute(f"CREATE TABLE l AS SELECT (i % 4990)::{lt} AS id, i % 7 AS v FROM range(5000) t(i)")
    con.execute(f"CREATE TABLE r AS SELECT i::{rt} AS id, i % 7 AS v FROM range(4990) t(i)")
    con.execute(f"INSERT INTO r VALUES (17::{rt}, 3), (17::{rt}, 3), (18::{rt}, 4)")
    seen = []
    for parts in (1, 2, 3, 7, 64):
        monkeypatch.setattr(bucket, "_key_parts", lambda rows, memory, p=parts: p)
        l, r = DuckDBSide(con, "l"), DuckDBSide(con, "r")
        scan = scan_buckets(l, r, ["id"], options=EngineOptions(verify_key_unique=True))
        seen.append((scan.duplicate_keys, scan.differing, scan.null_keys, scan.rows_right))
        # the duplicates found by hash are counted again by key, in four times as many parts
        assert l.metrics.scans == (2 if parts == 1 else 1 + parts + min(64, 4 * parts))
        with pytest.raises(EngineError, match="10 duplicate key row"):
            compare(l, r, ["id"], options=EngineOptions(verify_key_unique=True, recheck=False))
    assert seen[0][0] == {"left": 10, "right": 3}
    assert all(s == seen[0] for s in seen)


def test_cli_duplicate_key_is_an_error_when_the_check_is_split(tmp_path, monkeypatch):
    """The whole command at a real memory limit: enough keys to split, one duplicate, exit 2."""
    calls = []
    real = bucket._key_parts
    monkeypatch.setattr(bucket, "_KEY_BYTES", 3200)
    monkeypatch.setattr(bucket, "_key_parts",
                        lambda rows, memory: calls.append(real(rows, memory)) or calls[-1])
    con = _connect()
    l, r = tmp_path / "l.parquet", tmp_path / "r.parquet"
    con.execute(f"COPY (SELECT i AS id, i AS v FROM range(200000) t(i)) TO '{l}' (FORMAT parquet)")
    con.execute(f"COPY (SELECT i AS id, i AS v FROM range(200000) t(i)) TO '{r}' (FORMAT parquet)")
    args = [str(l), str(r), "--key", "id", "--engine", "bucket", "--memory-limit", "400MB", "--json"]
    out = CliRunner().invoke(app, args)
    assert out.exit_code == 0 and json.loads(out.stdout)["engine"]["used"] == "bucket"
    assert calls and calls[-1] > 1
    con.execute(f"COPY (SELECT i AS id, i AS v FROM range(200000) t(i) UNION ALL SELECT 77, 77) "
                f"TO '{r}' (FORMAT parquet)")
    out = CliRunner().invoke(app, args)
    assert out.exit_code == 2 and "duplicate" in out.output.lower()
