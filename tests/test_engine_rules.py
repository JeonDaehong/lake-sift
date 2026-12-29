"""Both comparison engines answer "equal or not" by the same rules (lakesift.rules).

Each case is one value on each side, used once as a value column and once as the key. The
DuckDB SQL engine must give the rules' answer. The bucket engine must give the same answer, or
refuse with an error where it cannot decide by the rules; it must never answer otherwise.
"""

from __future__ import annotations

import duckdb
import pytest

from lakesift import diff
from lakesift.core import DiffError
from lakesift.engine import DuckDBSide, EngineError, EngineOptions, compare

P53 = 2**53

# name, left type, left value, right type, right value, answer, how
#   how "cmp": both engines compare by value
#   how "text": the rules compare the values as text and refuse them as keys
#   how "none": the bucket engine has no canonical form for the type and refuses it
CASES = [
    ("date-midnight", "DATE", "'2024-01-01'", "TIMESTAMP", "'2024-01-01 00:00:00'", True, "cmp"),
    ("date-1us", "DATE", "'2024-01-01'", "TIMESTAMP", "'2024-01-01 00:00:00.000001'", False, "cmp"),
    ("date-tz-midnight", "DATE", "'2024-01-01'", "TIMESTAMPTZ", "'2024-01-01 00:00:00+00'", True, "cmp"),
    ("date-ns-midnight", "DATE", "'2024-01-01'", "TIMESTAMP_NS", "'2024-01-01 00:00:00'", True, "cmp"),
    ("date-ns-1ns", "DATE", "'2024-01-01'", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000000001'", False, "cmp"),
    ("date-1500-ts", "DATE", "'1500-03-01'", "TIMESTAMP", "'1500-03-01 00:00:00'", True, "cmp"),
    ("bigint-2^53+1-double", "BIGINT", str(P53 + 1), "DOUBLE", str(P53), False, "cmp"),
    ("bigint-2^53-double", "BIGINT", str(P53), "DOUBLE", str(P53), True, "cmp"),
    ("int-bigint", "INTEGER", "3", "BIGINT", "3", True, "cmp"),
    ("decimal-0.1-double", "DECIMAL(10,1)", "0.1", "DOUBLE", "0.1", True, "cmp"),
    ("decimal-0.3-double-sum", "DECIMAL(10,1)", "0.3", "DOUBLE", "0.1::DOUBLE + 0.2::DOUBLE", False, "cmp"),
    ("decimal-2^53+1-double", "DECIMAL(20,0)", str(P53 + 1), "DOUBLE", str(P53), False, "cmp"),
    ("decimal-scales", "DECIMAL(10,2)", "2.50", "DECIMAL(5,1)", "2.5", True, "cmp"),
    ("decimal-2.50-25.0", "DECIMAL(10,2)", "2.50", "DECIMAL(10,1)", "25.0", False, "cmp"),
    ("int-250-decimal-2.50", "INTEGER", "250", "DECIMAL(10,2)", "2.50", False, "cmp"),
    ("real-decimal", "FLOAT", "0.5", "DECIMAL(4,2)", "0.50", True, "cmp"),
    ("real-0.1-decimal", "FLOAT", "0.1", "DECIMAL(4,2)", "0.10", True, "cmp"),
    ("real-0.1-decimal-9", "FLOAT", "0.1", "DECIMAL(10,9)", "0.100000000", False, "cmp"),
    ("real-int-2^24+1", "FLOAT", str(2**24), "INTEGER", str(2**24 + 1), False, "cmp"),
    ("real-int-2^24", "FLOAT", str(2**24), "INTEGER", str(2**24), True, "cmp"),
    ("decimal-18-digits-double", "DECIMAL(20,18)", "0.100000000000000000", "DOUBLE", "0.1", False, "cmp"),
    ("decimal-exact-digits-double", "DECIMAL(20,18)", "0.100000000000000006", "DOUBLE", "0.1", True, "cmp"),
    ("decimal-9-digits-real", "DECIMAL(10,9)", "0.100000000", "FLOAT", "0.1", False, "cmp"),
    ("decimal-exact-digits-real", "DECIMAL(10,9)", "0.100000001", "FLOAT", "0.1", True, "cmp"),
    ("decimal-38-double", "DECIMAL(38,29)", "'0.12345678901234567890123456789'", "DOUBLE",
     "'0.12345678901234567890123456789'", False, "cmp"),
    # DuckDB prints a DECIMAL without digits before the point as ".1"
    ("decimal-5-5-scales", "DECIMAL(5,5)", "0.1", "DECIMAL(4,1)", "0.1", True, "cmp"),
    ("decimal-5-5-negative", "DECIMAL(5,5)", "-0.1", "DECIMAL(4,1)", "-0.1", True, "cmp"),
    ("decimal-5-5-zero-int", "DECIMAL(38,38)", "0", "INTEGER", "0", True, "cmp"),
    ("decimal-18-18-double", "DECIMAL(18,18)", "0.857142857142857095", "DOUBLE",
     "'0.857142857142857095'", True, "cmp"),
    ("decimal-18-18-double-off", "DECIMAL(18,18)", "0.857142857142857094", "DOUBLE",
     "'0.857142857142857095'", False, "cmp"),
    ("decimal-9-9-real", "DECIMAL(9,9)", "0.100000001", "FLOAT", "0.1", True, "cmp"),
    ("ubigint-2^63+1-double", "UBIGINT", str(2**63 + 1), "DOUBLE", str(2**63), False, "cmp"),
    ("ubigint-max", "UBIGINT", str(2**64 - 1), "UBIGINT", str(2**64 - 1), True, "cmp"),
    ("ubigint-max-double", "UBIGINT", str(2**64 - 1), "DOUBLE", str(2**64), False, "cmp"),
    ("hugeint-uhugeint", "HUGEINT", str(2**127 - 1), "UHUGEINT", str(2**127 - 2), False, "cmp"),
    ("hugeint-max", "HUGEINT", str(2**127 - 1), "HUGEINT", str(2**127 - 1), True, "cmp"),
    ("hugeint-double", "HUGEINT", str(2**100), "DOUBLE", str(float(2**100)), True, "cmp"),
    ("real-double", "FLOAT", "0.1", "DOUBLE", "0.1", False, "cmp"),
    ("neg-zero", "DOUBLE", "-0.0", "DOUBLE", "0.0", True, "cmp"),
    ("nan-nan", "DOUBLE", "'nan'", "DOUBLE", "'nan'", True, "cmp"),
    ("nan-1", "DOUBLE", "'nan'", "DOUBLE", "1", False, "cmp"),
    ("int-nan", "INTEGER", "1", "DOUBLE", "'nan'", False, "cmp"),
    ("tz-ns-1ns", "TIMESTAMPTZ", "'2024-01-01 00:00:00+00'", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000000001'", False, "cmp"),
    ("ts-ns-1ns", "TIMESTAMP", "'2024-01-01 00:00:00'", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000000001'", False, "cmp"),
    ("ts-ns-equal", "TIMESTAMP", "'2024-01-01 00:00:00.000001'", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000001'", True, "cmp"),
    ("ts-ns-negative", "TIMESTAMP", "'1969-12-31 23:59:59.999999'", "TIMESTAMP_NS", "'1969-12-31 23:59:59.999999'", True, "cmp"),
    ("ns-1ns", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000000001'", "TIMESTAMP_NS", "'2024-01-01 00:00:00.000000002'", False, "cmp"),
    ("ts-tz-utc", "TIMESTAMP", "'2024-01-01 09:00:00'", "TIMESTAMPTZ", "'2024-01-01 09:00:00+00'", True, "cmp"),
    ("ts_s-ts", "TIMESTAMP_S", "'2024-01-01 09:00:00'", "TIMESTAMP", "'2024-01-01 09:00:00'", True, "cmp"),
    ("ts_s-ns-year-3000", "TIMESTAMP_S", "'3000-01-01'", "TIMESTAMP_NS", "'2000-01-01'", False, "cmp"),
    ("ts_ms-year-3000", "TIMESTAMP_MS", "'3000-01-01'", "TIMESTAMP", "'3000-01-01'", True, "cmp"),
    ("ts-infinity-tz-null", "TIMESTAMP", "'infinity'", "TIMESTAMPTZ", "NULL", False, "cmp"),
    ("ts-infinity-tz", "TIMESTAMP", "'infinity'", "TIMESTAMPTZ", "'infinity'", True, "cmp"),
    ("ts-infinity-tz-minus", "TIMESTAMP", "'infinity'", "TIMESTAMPTZ", "'-infinity'", False, "cmp"),
    ("ts-null-ns-infinity", "TIMESTAMP", "NULL", "TIMESTAMP_NS", "'infinity'", False, "cmp"),
    ("ts-ns-infinity", "TIMESTAMP", "'infinity'", "TIMESTAMP_NS", "'infinity'", True, "cmp"),
    ("date-ts-infinity", "DATE", "'infinity'", "TIMESTAMP", "'infinity'", True, "cmp"),
    ("date-null-ts-infinity", "DATE", "NULL", "TIMESTAMP", "'infinity'", False, "cmp"),
    ("dates-1500", "DATE", "'1500-01-01'", "DATE", "'1500-01-10'", False, "cmp"),
    ("empty-vs-null", "VARCHAR", "''", "VARCHAR", "NULL", False, "cmp"),
    ("nfc-nfd", "VARCHAR", "'caf\u00e9'", "VARCHAR", "'cafe\u0301'", False, "cmp"),
    ("bool-bool", "BOOLEAN", "true", "BOOLEAN", "false", False, "cmp"),
    ("enum-enum", "ENUM('a', 'b')", "'a'", "ENUM('a', 'b')", "'a'", True, "cmp"),
    ("enum-varchar", "ENUM('a', 'b')", "'a'", "VARCHAR", "'a'", True, "text"),
    ("varchar-1-int", "VARCHAR", "'1'", "INTEGER", "1", True, "text"),
    ("varchar-01-int", "VARCHAR", "'01'", "INTEGER", "1", False, "text"),
    ("bool-int", "BOOLEAN", "true", "INTEGER", "1", False, "text"),
    ("blob-varchar", "BLOB", "'a'", "VARCHAR", "'a'", True, "text"),
    ("uuid-varchar", "UUID", "'00000000-0000-0000-0000-000000000001'", "VARCHAR",
     "'00000000-0000-0000-0000-000000000001'", True, "text"),
    ("time-ns-1ns", "TIME_NS", "'00:00:00.000000001'", "TIME_NS", "'00:00:00.000000002'", False, "none"),
    ("time", "TIME", "'01:02:03'", "TIME", "'01:02:03'", True, "none"),
    ("list", "INTEGER[]", "[1,2]", "INTEGER[]", "[1,2]", True, "none"),
    ("list-neg-zero", "DOUBLE[]", "[-0.0]", "DOUBLE[]", "[0.0]", True, "none"),
    ("struct", "STRUCT(a INTEGER)", "{'a': 1}", "STRUCT(a INTEGER)", "{'a': 2}", False, "none"),
    ("map", "MAP(VARCHAR, INTEGER)", "MAP{'a': 1}", "MAP(VARCHAR, INTEGER)", "MAP{'a': 1}", True, "none"),
    ("interval", "INTERVAL", "INTERVAL 1 DAY", "INTERVAL", "INTERVAL 1 DAY", True, "none"),
]


class _Query:
    """A core diff source over a DuckDB query."""

    def __init__(self, sql: str) -> None:
        self.sql = sql

    def to_relation(self, con, *, columns=None):
        rel = con.from_query(self.sql)
        return rel if columns is None else rel.project(", ".join(f'"{c}"' for c in columns))


def _sql(role: str, typ: str, value: str) -> str:
    if role == "value":
        return f"SELECT CAST(1 AS INTEGER) AS id, CAST({value} AS {typ}) AS v"
    return f"SELECT CAST({value} AS {typ}) AS id, 1 AS v"


def _core(role, lt, lv, rt, rv):
    try:
        with diff(_Query(_sql(role, lt, lv)), _Query(_sql(role, rt, rv)), key=["id"]) as r:
            s = r.summary()
            return not (s["changed"] or s["added"] or s["removed"])
    except DiffError:
        return "refused"


def _engine(role, lt, lv, rt, rv, fingerprint="auto"):
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"CREATE TABLE l AS {_sql(role, lt, lv)}")
    con.execute(f"CREATE TABLE r AS {_sql(role, rt, rv)}")
    try:
        res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                      options=EngineOptions(recheck=False, fingerprint=fingerprint))
    except EngineError:
        return "refused"
    return res.verdict == "same"


def _expected(role, answer, how, lv, rv):
    if role == "key" and how == "text":
        return "refused", "refused"
    core = answer
    engine = "refused" if how in ("text", "none") else answer
    return core, engine


@pytest.mark.parametrize("role", ["value", "key"])
@pytest.mark.parametrize("name,lt,lv,rt,rv,answer,how", CASES, ids=[c[0] for c in CASES])
def test_both_engines_follow_the_rules(role, name, lt, lv, rt, rv, answer, how):
    if role == "key" and "NULL" in (lv, rv):
        pytest.skip("a NULL key is tested on its own")
    want_core, want_engine = _expected(role, answer, how, lv, rv)
    assert _core(role, lt, lv, rt, rv) == want_core
    assert _engine(role, lt, lv, rt, rv) == want_engine
    if want_engine != "refused":
        assert _engine(role, lt, lv, rt, rv, fingerprint="portable") == want_engine


def test_null_and_duplicate_keys_are_errors_in_both():
    con = duckdb.connect()
    for name, rows in (("null", "(1), (NULL)"), ("dup", "(1), (1)")):
        con.execute(f"CREATE TABLE l_{name} AS SELECT * FROM (VALUES {rows}) t(id)")
        con.execute(f"CREATE TABLE r_{name} AS SELECT * FROM (VALUES (1)) t(id)")
        with pytest.raises(DiffError):
            with diff(_Query(f"SELECT * FROM (VALUES {rows}) t(id)"),
                      _Query("SELECT 1 AS id"), key=["id"]):
                pass
        with pytest.raises(EngineError):
            compare(DuckDBSide(con, f"l_{name}"), DuckDBSide(con, f"r_{name}"), ["id"],
                    options=EngineOptions(recheck=False))


def test_native_fingerprint_needs_identical_types():
    """DuckDB's hash() hashes a DECIMAL by its stored integer: 2.50 and 25.0 (and the integer
    250) hash alike. Asking for the native fingerprint across types is refused."""
    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT 1 AS id, CAST(2.50 AS DECIMAL(10,2)) AS v")
    con.execute("CREATE TABLE r AS SELECT 1 AS id, CAST(25.0 AS DECIMAL(10,1)) AS v")
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                  options=EngineOptions(recheck=False))
    assert res.fingerprint == "portable" and res.verdict == "different"
    with pytest.raises(EngineError):
        compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                options=EngineOptions(recheck=False, fingerprint="native"))
