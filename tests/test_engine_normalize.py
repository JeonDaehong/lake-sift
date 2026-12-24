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

from lakesift import rules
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


_FIELD = st.one_of(st.none(), st.text(alphabet="N',x\\ 0", max_size=4))


@settings(max_examples=500, deadline=None)
@given(st.lists(_FIELD, max_size=4), st.lists(_FIELD, max_size=4))
def test_row_text_is_injective(a, b):
    """Two rows share a text only when their canonical fields are equal: separators and quotes
    inside values, the NULL mark 'N' and the string 'N', empty strings and NULL all differ."""
    assert (n.fields_text(a) == n.fields_text(b)) == (a == b)


@settings(max_examples=500, deadline=None)
@given(st.floats(allow_nan=False))
def test_float_text_keeps_every_digit(v):
    """17 significant digits identify a double: the text parses back to the same double."""
    t = n.canon_float(v)
    assert float(t.replace("Inf", "inf")) == v


@settings(max_examples=300, deadline=None)
@given(st.decimals(allow_nan=False, allow_infinity=False, places=12)
       | st.integers(min_value=-(2 ** 127), max_value=2 ** 127))
def test_exact_text_keeps_the_value(v):
    t = n.canon_exact(v)
    assert decimal.Decimal(t) == decimal.Decimal(v)
    for mode, ft in ((n.M_FLOAT_RT, "DOUBLE"), (n.M_FLOAT32_RT, "FLOAT")):
        typ = "HUGEINT" if isinstance(v, int) else "DECIMAL(38,12)"
        if isinstance(v, decimal.Decimal) and abs(v) >= 10 ** 26:
            continue
        x = n.canonical_text(v, mode, typ)
        # either the float itself, or "x" and the exact value: never another number's float
        if x.startswith("x"):
            assert decimal.Decimal(x[1:]) == decimal.Decimal(v)
        else:
            assert x == n.canon_float(rules.to_float(v, ft))


def test_plan_follows_the_rules():
    # an exact number against a double: compared exactly, not rounded to a double
    p = n.plan_column("amount", n.INT, n.FLOAT)
    assert (p.left_mode, p.right_mode) == (n.M_FLOAT_RT, n.M_FLOAT) and not p.lossy
    # microseconds against nanoseconds: compared in nanoseconds
    p = n.plan_column("ts", n.TS_NS, n.TS)
    assert (p.left_mode, p.right_mode) == (n.M_TS_NS, n.M_US_AS_NS) and not p.lossy
    p = n.plan_column("d", n.DATE, n.TS)
    assert (p.left_mode, p.right_mode) == (n.M_DATE_US, n.M_TS_US)
    assert n.plan_column("ts", n.TS_NS, n.TS_NS).left_mode == n.M_TS_NS
    assert not n.plan_column("x", n.INT, n.DECIMAL).lossy
    with pytest.raises(n.NormalizeError):
        n.plan_column("j", n.UNSUPPORTED, n.TEXT)


@pytest.mark.parametrize("lt,rt,key", [
    ("VARCHAR", "INTEGER", False),  # the rules compare these as text
    ("BOOLEAN", "INTEGER", False),
    ("UUID", "VARCHAR", False),
    ("BLOB", "VARCHAR", True),
    ("VARCHAR", "INTEGER", True),  # refused as a key
    ("TIME", "TIME", False),  # no canonical form
    ("INTEGER[]", "INTEGER[]", False),
    ("NUMERIC", "DOUBLE", False),  # a decimal with no declared scale against a double
])
def test_plan_refuses_what_the_engine_cannot_decide(lt, rt, key):
    with pytest.raises(n.NormalizeError):
        n.plan_column("c", n.family_of(lt), n.family_of(rt), lt, rt, key=key)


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


D = decimal.Decimal
# exact numbers compared with a float: the float text when they round-trip, else "x" + exact
EXACT_AS_FLOAT = [
    ("BIGINT", [0, 3, -7, 2 ** 53, 2 ** 53 + 1, -(2 ** 53 + 1), 2 ** 62 + 1024, 2 ** 63 - 1,
                -(2 ** 63)], n.INT, n.M_FLOAT_RT),
    ("HUGEINT", [2 ** 100, 2 ** 100 + 1, 2 ** 127 - 1, -(2 ** 127)], n.INT, n.M_FLOAT_RT),
    ("UBIGINT", [2 ** 64 - 1, 2 ** 63, 2 ** 63 + 1], n.INT, n.M_FLOAT_RT),
    ("INTEGER", [2 ** 24, 2 ** 24 + 1, -(2 ** 31)], n.INT, n.M_FLOAT32_RT),
    ("DECIMAL(20,18)", [D("0.100000000000000000"), D("0.100000000000000006"), D("1.5"),
                        D("-0.000000000000000001"), D("0")], n.DECIMAL, n.M_FLOAT_RT),
    ("DECIMAL(38,29)", [D("0.12345678901234567890123456789"), D("0.1")], n.DECIMAL, n.M_FLOAT_RT),
    ("DECIMAL(10,9)", [D("0.100000000"), D("0.100000001"), D("1.5")], n.DECIMAL, n.M_FLOAT32_RT),
    ("DECIMAL(38,0)", [D(10 ** 37), D(2 ** 100), D(10 ** 38 - 1)], n.DECIMAL, n.M_FLOAT_RT),
    ("DECIMAL(3,2)", [D("0.13"), D("0.12"), D("-0.13")], n.DECIMAL, n.M_FLOAT_RT),
]
TIME_UNITS = [
    ("DATE", DATES, n.DATE, n.M_DATE_US),
    ("DATE", DATES, n.DATE, n.M_DATE_NS),
    ("TIMESTAMP", TIMESTAMPS, n.TS, n.M_US_AS_NS),
]


def _bind(v):
    """Exact numbers go in as text: a bound Decimal or a wide int may pass through a double."""
    return str(v) if isinstance(v, (int, decimal.Decimal)) and not isinstance(v, bool) else v


@pytest.mark.parametrize("type_sql,values,family,mode", EXACT_AS_FLOAT + TIME_UNITS)
def test_duckdb_cross_type_modes_match_reference(type_sql, values, family, mode):
    d = DuckDBDialect()
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t (i INTEGER, v {type_sql})")
    con.executemany("INSERT INTO t VALUES (?, ?)", [[i, _bind(v)] for i, v in enumerate(values + [None])])
    canon = d.canon("v", family, mode, type_sql)
    got = con.execute(f"SELECT {canon}, {d.field(canon, mode)} FROM t ORDER BY i").fetchall()
    want = [(n.canonical_text(v, mode, type_sql), n.field_text(n.canonical_text(v, mode, type_sql)))
            for v in values + [None]]
    assert got == want


@pytest.mark.parametrize("type_sql,values,family,mode", EXACT_AS_FLOAT)
def test_duckdb_exact_as_float_fingerprint_matches_the_float_side(type_sql, values, family, mode):
    """In the bucket scan an exact value that round-trips must print like the float itself."""
    d = DuckDBDialect()
    ft = "FLOAT" if mode == n.M_FLOAT32_RT else "DOUBLE"
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t (i INTEGER, v {type_sql})")
    con.executemany("INSERT INTO t VALUES (?, ?)", [[i, _bind(v)] for i, v in enumerate(values)])
    rows = con.execute(f"SELECT {d.fp_canon('v', family, mode, type_sql)}, "
                       f"{d.float_fp(f'CAST(CAST(CAST(v AS VARCHAR) AS {ft}) AS DOUBLE)')} "
                       "FROM t ORDER BY i").fetchall()
    for (fp, float_fp), v in zip(rows, values):
        if n.canonical_text(v, mode, type_sql).startswith("x"):
            assert fp.startswith("x")
        else:
            assert fp == float_fp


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


def test_ns_against_a_microsecond_side_is_compared_in_ns():
    """-500 ns vs 0 µs: compared as nanoseconds, the rows differ."""
    from lakesift.engine import DIFFERENT, DuckDBSide, EngineOptions, compare

    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT 1 AS id, make_timestamp_ns(-500) AS t")
    con.execute("CREATE TABLE r AS SELECT 1 AS id, make_timestamp(0) AS t")
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=EngineOptions(recheck=False))
    assert res.verdict == DIFFERENT
    assert res.diffs[0].detail == (("t", "-500", "0"),)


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


@pytest.mark.parametrize("type_sql,rule_type,values,family,mode", [
    ("bigint", "BIGINT", [0, 3, -7, 2 ** 53, 2 ** 53 + 1, 2 ** 62, 2 ** 62 + 1, 2 ** 62 + 1024,
                          2 ** 63 - 1, -(2 ** 63), -(2 ** 62) - 1024], n.INT, n.M_FLOAT_RT),
    ("bigint", "BIGINT", [2 ** 24, 2 ** 24 + 1, 2 ** 62 + 2 ** 39, 2 ** 62 + 1024, -(2 ** 63)],
     n.INT, n.M_FLOAT32_RT),
    ("integer", "INTEGER", [2 ** 24 + 1, -(2 ** 31), 2 ** 31 - 1], n.INT, n.M_FLOAT32_RT),
    ("date", "DATE", DATES, n.DATE, n.M_DATE_US),
    ("date", "DATE", DATES, n.DATE, n.M_DATE_NS),
    ("timestamp", "TIMESTAMP", TIMESTAMPS, n.TS, n.M_US_AS_NS),
])
def test_postgres_cross_type_modes_match_reference(pg, type_sql, rule_type, values, family, mode):
    d = PostgresDialect()
    pg.execute("DROP TABLE IF EXISTS t")
    pg.execute(f"CREATE TABLE t (i int, v {type_sql})")
    with pg.cursor() as cur:
        cur.executemany("INSERT INTO t VALUES (%s, %s)", list(enumerate(values + [None])))
    canon = d.canon("v", family, mode, rule_type)
    got = [tuple(r) for r in pg.execute(f"SELECT {canon}, {d.field(canon, mode)} FROM t ORDER BY i").fetchall()]
    want = [(n.canonical_text(v, mode, rule_type), n.field_text(n.canonical_text(v, mode, rule_type)))
            for v in values + [None]]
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
