"""Conformance: SQL generated for each engine == the Python reference, byte for byte."""

from __future__ import annotations

import datetime as dt
import decimal
import math
import struct
import sys
import uuid

import duckdb
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lakesift.engine import normalize as n
from lakesift.engine.dialects import DuckDBDialect, PostgresDialect

from engine_support import start_postgres

UTC = dt.timezone.utc

FLOATS = [2.806635194614889e16, 0.0, -0.0, 0.1, -0.3, 0.71, 1.1, 0.1 + 0.2, 1e-7, 1e308, -1e308, 5e-324, 2.2250738585072014e-308,
          1e22, 1e16, 1e15, 123456789012345678.0, 2.0 ** 53, 2.0 ** 53 + 2, 1.5, 100.0, 1e-5, 123.456,
          float("nan"), float("inf"), float("-inf"), 9007199254740993.0, 0.1 * 3, 1 / 3]
DECIMALS = ["0", "-0.0", "1.10", "1.1000", "0.71", "-0.3", "100", "100.00", "0.0001",
            "99999999999999999999999999999.999999999", "-99999999999999999999999999999.999999999"]
TEXTS = ["", "N", ":", "<null>", "|", "a|b", "1:N", "é", "한국어", "\U0001F600", " pad ", "tab\tx", "NULL"]
TIMESTAMPS = [dt.datetime(1970, 1, 1), dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
              dt.datetime(2024, 3, 10, 2, 30, 0, 123456), dt.datetime(1900, 1, 1, 0, 0, 0, 1),
              dt.datetime(2262, 4, 11), dt.datetime(1, 1, 1)]
DATES = [dt.date(1970, 1, 1), dt.date(1969, 12, 31), dt.date(2000, 2, 29), dt.date(1, 1, 1),
         dt.date(9999, 12, 31)]


def test_canonical_float_text_layouts():
    assert n.canon_float(0.1) == "1.0000000000000001e-01"
    assert n.canon_float(1e22) == "1.0000000000000000e+22"
    assert n.canon_float(-1.5e-07) == "-1.4999999999999999e-07"
    assert n.canon_float(1.5e300) == "1.5000000000000001e+300"
    # A double whose "shortest" text differs between Postgres (Ryu) and Python/DuckDB.
    assert n.canon_float(2.806635194614889e16) == "2.8066351946148888e+16"
    assert n.canon_float(-0.0) == "0"
    assert n.canon_float(float("nan")) == "NaN"
    # Exact, not rounded: neighbouring doubles stay different.
    assert n.canon_float(0.1 + 0.2) != n.canon_float(0.3)
    assert n.canon_float(2.0 ** 53) != n.canon_float(2.0 ** 53 + 2)


def test_fields_cannot_collide():
    t = n.row_text
    assert t(["a|b", "c"], ["text", "text"]) != t(["a", "b|c"], ["text", "text"])
    assert t([None], ["text"]) != t(["<null>"], ["text"]) != t([""], ["text"])
    assert t(["1", "11"], ["text", "text"]) != t(["11", "1"], ["text", "text"])
    assert t(["N"], ["text"]) != t([None], ["text"])


def test_plan_records_lower_precision():
    p = n.plan_column("amount", n.INT, n.FLOAT)
    assert p.left_mode == p.right_mode == n.M_FLOAT and p.lossy
    p = n.plan_column("ts", n.TS_NS, n.TS)
    assert p.left_mode == n.M_TS_US and p.lossy
    p = n.plan_column("ts", n.TS_NS, n.TS_NS)
    assert p.left_mode == n.M_TS_NS and not p.lossy
    assert not n.plan_column("x", n.INT, n.DECIMAL).lossy
    with pytest.raises(n.NormalizeError):
        n.plan_column("j", n.UNSUPPORTED, n.TEXT)


# -- DuckDB -------------------------------------------------------------------------------------


def _duck_canon(type_sql: str, values, family: str, mode: str):
    d = DuckDBDialect()
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t (i INTEGER, v {type_sql})")
    con.executemany("INSERT INTO t VALUES (?, ?)", [[i, v] for i, v in enumerate(values)])
    q = f"SELECT {d.canon('v', family, mode)}, {d.field(d.canon('v', family, mode))} FROM t ORDER BY i"
    return con.execute(q).fetchall()


@pytest.mark.parametrize("type_sql,values,family,mode", [
    ("DOUBLE", FLOATS, n.FLOAT, n.M_FLOAT),
    ("DECIMAL(38,9)", [decimal.Decimal(x) for x in DECIMALS], n.DECIMAL, n.M_EXACT),
    ("BIGINT", [0, -1, 2 ** 63 - 1, -(2 ** 63), 10], n.INT, n.M_EXACT),
    ("VARCHAR", TEXTS, n.TEXT, n.M_TEXT),
    ("TIMESTAMP", TIMESTAMPS, n.TS, n.M_TS_US),
    ("DATE", DATES, n.DATE, n.M_DATE),
    ("BOOLEAN", [True, False], n.BOOL, n.M_BOOL),
    ("UUID", [uuid.UUID("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11")], n.UUID, n.M_UUID),
    ("BLOB", [b"", b"\x00\xff", b"abc"], n.BLOB, n.M_BLOB),
])
def test_duckdb_matches_reference(type_sql, values, family, mode):
    got = _duck_canon(type_sql, values + [None], family, mode)
    want = [(n.canonical_text(v, mode), n.field_text(n.canonical_text(v, mode))) for v in values + [None]]
    assert got == want


def test_duckdb_float4_widens_exactly():
    got = _duck_canon("FLOAT", [0.1, 1.5, 3.4e38], n.FLOAT, n.M_FLOAT)
    want = [n.canon_float(struct.unpack("f", struct.pack("f", v))[0]) for v in [0.1, 1.5, 3.4e38]]
    assert [g[0] for g in got] == want


def test_duckdb_timestamptz_is_utc_instant():
    con = duckdb.connect()
    d = DuckDBDialect()
    con.execute("SET TimeZone = 'Asia/Seoul'")  # session zone must not matter
    got = con.execute(f"SELECT {d.canon('x', n.TSTZ, n.M_TS_US)} FROM "
                      "(SELECT TIMESTAMPTZ '2024-01-02 03:04:05.5+09' AS x)").fetchone()[0]
    assert got == n.canonical_text(dt.datetime(2024, 1, 1, 18, 4, 5, 500000, tzinfo=UTC), n.M_TS_US)


def test_duckdb_ns_floors_to_us():
    con = duckdb.connect()
    d = DuckDBDialect()
    got = con.execute(f"SELECT {d.canon('x', n.TS_NS, n.M_TS_US)}, {d.canon('x', n.TS_NS, n.M_TS_NS)} FROM "
                      "(SELECT TIMESTAMP_NS '1969-12-31 23:59:59.999999999' AS x)").fetchone()
    assert got == (n.canonical_text(-1, n.M_TS_US), n.canonical_text(-1, n.M_TS_NS))


@pytest.mark.parametrize("ns", [-1, -500, -999, -1000, -1001, -1_500_000_001, 1, 999, 1001,
                                -2_208_988_800_000_000_001, 1_704_067_200_123_456_789])
def test_duckdb_ns_to_us_floors_for_every_duckdb_version(ns):
    """DuckDB 1.5 truncates epoch_us(TIMESTAMP_NS) toward zero; the canonical rule is floor."""
    con = duckdb.connect()
    sql = DuckDBDialect().canon("x", n.TS_NS, n.M_TS_US)
    got = con.execute(f"SELECT {sql} FROM (SELECT make_timestamp_ns(CAST(? AS BIGINT)) AS x)",
                      [ns]).fetchone()[0]
    assert got == str(ns // 1000)


def test_ns_floor_decides_the_verdict_against_a_microsecond_side():
    """-0.5 µs (ns side) vs 0 µs (µs side): floor gives -1 µs, so the rows differ."""
    from lakesift.engine import DIFFERENT, DuckDBSide, EngineOptions, compare

    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT 1 AS id, make_timestamp_ns(-500) AS t")
    con.execute("CREATE TABLE r AS SELECT 1 AS id, make_timestamp(0) AS t")
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=EngineOptions(recheck=False))
    assert res.verdict == DIFFERENT
    assert res.diffs[0].detail == (("t", "-1", "0"),)


@settings(max_examples=300, deadline=None)
@given(st.lists(st.floats(allow_nan=True, allow_infinity=True), min_size=1, max_size=40))
def test_duckdb_random_doubles(values):
    got = [g[0] for g in _duck_canon("DOUBLE", values, n.FLOAT, n.M_FLOAT)]
    assert got == [n.canon_float(v) for v in values]


@settings(max_examples=100, deadline=None)
@given(st.lists(st.text(max_size=12), min_size=1, max_size=20))
def test_duckdb_random_text_fields(values):
    values = [v.replace("\x00", "") for v in values]
    got = [g[1] for g in _duck_canon("VARCHAR", values, n.TEXT, n.M_TEXT)]
    assert got == [n.field_text(v) for v in values]


@settings(max_examples=100, deadline=None)
@given(st.lists(st.decimals(min_value=-10 ** 20, max_value=10 ** 20, places=6, allow_nan=False),
                min_size=1, max_size=20))
def test_duckdb_random_decimals(values):
    got = [g[0] for g in _duck_canon("DECIMAL(38,6)", values, n.DECIMAL, n.M_EXACT)]
    assert got == [n.canon_exact(v) for v in values]


# -- Postgres -----------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg():
    srv, uri = start_postgres()
    import psycopg

    from lakesift.engine.sides import set_utc

    conn = psycopg.connect(uri, autocommit=True)
    conn.prepare_threshold = None  # column types change between tests
    set_utc(conn.cursor())
    conn.execute("SET extra_float_digits = 1")
    yield conn
    conn.close()


def _pg_canon(conn, type_sql, values, family, mode):
    d = PostgresDialect()
    conn.execute("DROP TABLE IF EXISTS t")
    conn.execute(f"CREATE TABLE t (i int, v {type_sql})")
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO t VALUES (%s, %s)", [(i, v) for i, v in enumerate(values)])
    q = f"SELECT {d.canon('v', family, mode)}, {d.field(d.canon('v', family, mode))} FROM t ORDER BY i"
    return [tuple(r) for r in conn.execute(q).fetchall()]


@pytest.mark.parametrize("type_sql,values,family,mode", [
    ("double precision", FLOATS, n.FLOAT, n.M_FLOAT),
    ("numeric(38,9)", [decimal.Decimal(x) for x in DECIMALS], n.DECIMAL, n.M_EXACT),
    ("numeric", [decimal.Decimal(x) for x in DECIMALS] + [decimal.Decimal("NaN")], n.DECIMAL, n.M_EXACT),
    ("bigint", [0, -1, 2 ** 63 - 1, -(2 ** 63), 10], n.INT, n.M_EXACT),
    ("text", TEXTS, n.TEXT, n.M_TEXT),
    ("timestamp", TIMESTAMPS, n.TS, n.M_TS_US),
    ("date", DATES, n.DATE, n.M_DATE),
    ("boolean", [True, False], n.BOOL, n.M_BOOL),
    ("uuid", [uuid.UUID("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11")], n.UUID, n.M_UUID),
    ("bytea", [b"", b"\x00\xff", b"abc"], n.BLOB, n.M_BLOB),
])
def test_postgres_matches_reference(pg, type_sql, values, family, mode):
    got = _pg_canon(pg, type_sql, values + [None], family, mode)
    want = [(n.canonical_text(v, mode), n.field_text(n.canonical_text(v, mode))) for v in values + [None]]
    assert got == want


def test_postgres_char_padding_and_float4(pg):
    got = _pg_canon(pg, "character(5)", ["ab", "ab   "], n.TEXT, n.M_TEXT)
    assert [g[0] for g in got] == ["ab", "ab"]
    got = _pg_canon(pg, "real", [0.1, 1.5], n.FLOAT, n.M_FLOAT)
    assert [g[0] for g in got] == [n.canon_float(struct.unpack("f", struct.pack("f", v))[0])
                                   for v in [0.1, 1.5]]


def test_postgres_timestamptz(pg):
    d = PostgresDialect()
    try:
        pg.execute("SET TIME ZONE 'Asia/Seoul'")
    except Exception:
        pg.execute("SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE")
    try:
        got = pg.execute(f"SELECT {d.canon('x', n.TSTZ, n.M_TS_US)} FROM "
                         "(SELECT timestamptz '2024-01-02 03:04:05.5+09' AS x) s").fetchone()[0]
    finally:
        from lakesift.engine.sides import set_utc
        set_utc(pg.cursor())
    assert got == n.canonical_text(dt.datetime(2024, 1, 1, 18, 4, 5, 500000, tzinfo=UTC), n.M_TS_US)


def test_postgres_md5_bits_match(pg):
    d = PostgresDialect()
    h = n.md5_hex("4:abcd1:N")
    got = pg.execute(f"SELECT {d.hex32('md5(%s)', 1)}, {d.hex32('md5(%s)', 9)}",
                     ("4:abcd1:N", "4:abcd1:N")).fetchone()
    assert tuple(got) == n.hi_lo(h)


@settings(max_examples=200, deadline=None)
@given(st.lists(st.floats(allow_nan=True, allow_infinity=True), min_size=1, max_size=40))
def test_postgres_random_doubles(pg, values):
    if sys.platform == "win32":
        # Postgres built with MSVC rounds an exact decimal tie at the 17th digit half-up
        # (1000000000000000.25 -> ...03e+15); glibc builds round half-even like Python and DuckDB
        # (checked on PG 16.16 / Ubuntu 24.04). A tie can only cause a false difference.
        values = [v for v in values if not _tie_at_17(v)]
    got = [g[0] for g in _pg_canon(pg, "double precision", values, n.FLOAT, n.M_FLOAT)]
    assert got == [n.canon_float(v) for v in values]


def _tie_at_17(v: float) -> bool:
    if not math.isfinite(v) or v == 0:
        return False
    digits = decimal.Decimal(v).as_tuple().digits
    digits = digits[next(i for i, d in enumerate(digits) if d):]
    return len(digits) > 17 and digits[17] == 5 and not any(digits[18:])


def test_float_tie_detector():
    assert _tie_at_17(1000000000000000.25) and not _tie_at_17(0.1) and not _tie_at_17(1.5)


@pytest.mark.parametrize("text", ["4:abcd1:N", "", "é", "x" * 100])
def test_signed64_matches_on_both_engines(pg, text):
    want = n.signed64(n.md5_hex(text))
    duck = duckdb.connect().execute(f"SELECT {DuckDBDialect().hex64('md5(x)')} FROM (SELECT ? AS x)",
                                    [text]).fetchone()[0]
    pgv = pg.execute(f"SELECT {PostgresDialect().hex64('md5(%s)')}", (text,)).fetchone()[0]
    assert int(duck) == int(pgv) == want


# -- float fingerprint form of the bucket scan (exact, cheaper than %.16e) -------------------------


def _check_fp(text: str, v: float) -> None:
    """``text`` must denote exactly ``v``: '0', 'NaN', '±Inf' or [-]MpE with |v| = M*2^(E-52)."""
    from fractions import Fraction

    if math.isnan(v):
        assert text == "NaN"
    elif math.isinf(v):
        assert text == ("Inf" if v > 0 else "-Inf")
    elif v == 0:
        assert text == "0"
    else:
        neg = text.startswith("-")
        m, e = text.lstrip("-").split("p")
        assert neg == (v < 0)
        assert Fraction(int(m)) * Fraction(2) ** (int(e) - 52) == Fraction(abs(v))
        assert 2 ** 52 <= int(m) < 2 ** 54  # normalized up to the half-step choice of E


_FP_EDGE = [0.0, -0.0, 1.0, 8.0, 0.5, 2.0 ** 52, 2.0 ** 53 + 2, -3.5, 0.1, 1 / 3, 1e-300, 5e-324,
            2.2250738585072014e-308, 1.7976931348623157e308, -1.7976931348623157e308,
            float("nan"), float("inf"), float("-inf"), 1.4142135623730951, 2.828427124746190]


@settings(max_examples=200, deadline=None)
@given(st.lists(st.floats(allow_nan=True, allow_infinity=True), min_size=1, max_size=40))
def test_duckdb_float_fingerprint_is_exact(values):
    con = duckdb.connect()
    con.execute("CREATE TABLE t (i INT, v DOUBLE)")
    con.executemany("INSERT INTO t VALUES (?, ?)", [[i, v] for i, v in enumerate(values + _FP_EDGE)])
    rows = con.execute(f"SELECT {DuckDBDialect().float_fp('v')} FROM t ORDER BY i").fetchall()
    for (text,), v in zip(rows, values + _FP_EDGE):
        _check_fp(text, v)


@settings(max_examples=100, deadline=None)
@given(st.lists(st.floats(allow_nan=True, allow_infinity=True), min_size=1, max_size=40))
def test_postgres_float_fingerprint_is_exact_and_matches_duckdb(pg, values):
    vals = values + _FP_EDGE
    pg.execute("DROP TABLE IF EXISTS fpt")
    pg.execute("CREATE TABLE fpt (i int, v double precision)")
    with pg.cursor() as cur:
        cur.executemany("INSERT INTO fpt VALUES (%s, %s)", list(enumerate(vals)))
    got = [r[0] for r in pg.execute(f"SELECT {PostgresDialect().float_fp('v')} FROM fpt ORDER BY i").fetchall()]
    for text, v in zip(got, vals):
        _check_fp(text, v)
    con = duckdb.connect()
    con.execute("CREATE TABLE t (i INT, v DOUBLE)")
    con.executemany("INSERT INTO t VALUES (?, ?)", [[i, v] for i, v in enumerate(vals)])
    duck = [r[0] for r in con.execute(f"SELECT {DuckDBDialect().float_fp('v')} FROM t ORDER BY i").fetchall()]
    # Same text on both engines (a rare ulp difference in ln near log2|x| = k + 0.5 would only
    # cost a drill-down, but it has not been seen; this pins it).
    assert got == duck
