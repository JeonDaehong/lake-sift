# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 JeonDaehong
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The fingerprint PostgreSQL computes against the one DuckDB computes, on random values.

For every supported column type pair (a PostgreSQL type on one side, a DuckDB type on the other)
random values go into both engines. For every value pair the two fingerprint texts (the cheap
form of the bucket scan and the canonical form) must be equal exactly when
:func:`lakesift.rules.equal` says the values are equal. Equal texts for unequal values would let
a difference pass unseen; the other way round only costs a read.

Each PostgreSQL value is also read the way a comparison reads it (into DuckDB) and must come back
with the same canonical text, so the read is exact too.

LAKESIFT_PG_FP_EXAMPLES sets the number of random examples per type pair (default 25).
"""

from __future__ import annotations

import datetime as dt
import math
import os
import struct
import uuid
from decimal import Context, Decimal

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from lakesift import rules
from lakesift.engine import normalize as n
from lakesift.engine.dialects import DuckDBDialect, PostgresDialect

from engine_support import start_postgres

EXAMPLES = int(os.environ.get("LAKESIFT_PG_FP_EXAMPLES", "25"))
UTC = dt.timezone.utc
EPOCH = dt.datetime(1970, 1, 1)
P53 = 2**53
NS_MIN, NS_MAX = -(2**63) + 1, 2**63 - 1


def f32(v: float) -> float:
    return struct.unpack("f", struct.pack("f", v))[0]


def us_of(t: dt.datetime) -> int:
    t = t.astimezone(UTC).replace(tzinfo=None) if t.tzinfo else t
    d = t - EPOCH
    return (d.days * 86_400 + d.seconds) * 10**6 + d.microseconds


# -- value strategies ---------------------------------------------------------------------------

ints64 = st.one_of(st.integers(-(2**63), 2**63 - 1), st.integers(P53 - 4, P53 + 4),
                   st.sampled_from([0, -1, 2**62, 2**62 + 1024, 2**63 - 1, -(2**63)]))
ints32 = st.integers(-(2**31), 2**31 - 1)
floats = st.one_of(st.floats(), st.sampled_from([0.0, -0.0, math.nan, math.inf, -math.inf,
                                                 float(P53), float(P53 + 2), 0.1, 1 / 3]))
floats32 = st.floats(width=32)
texts = st.text(alphabet=st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00"),
                max_size=12) | st.sampled_from(["", "N", "'", ",", "a,b", "'N'", "''", "caf\u00e9",
                                                "cafe\u0301", "NULL"])
dates = st.dates()
stamps = st.datetimes(min_value=dt.datetime(1, 1, 1), max_value=dt.datetime(9999, 12, 31))
offsets = st.integers(-14 * 60, 14 * 60).map(lambda m: dt.timezone(dt.timedelta(minutes=m)))
stamps_tz = st.builds(lambda t, z: t.replace(tzinfo=z),
                      st.datetimes(min_value=dt.datetime(2, 1, 1), max_value=dt.datetime(9998, 12, 31)),
                      offsets)
ns_range = st.integers(-(2**62), 2**62)


def decimals(p: int, s: int):
    """Every DECIMAL(p,s) value is an integer of at most p digits times 10^-s (built exactly:
    st.decimals rounds its bounds to 28 digits)."""
    top = 10**p - 1
    return st.one_of(st.integers(-top, top), st.sampled_from([top, -top, 0, 1, -1])).map(
        lambda i: Decimal(i).scaleb(-s, Context(prec=100)))


# (PostgreSQL type, DuckDB type, PostgreSQL values, DuckDB values from the PostgreSQL values,
#  more DuckDB values)
def _date_mid(d):
    return dt.datetime(d.year, d.month, d.day)


PAIRS = {
    "bigint/BIGINT": ("bigint", "BIGINT", ints64, lambda v: v, ints64),
    "integer/BIGINT": ("integer", "BIGINT", ints32, lambda v: v, ints64),
    "smallint/INTEGER": ("smallint", "INTEGER", st.integers(-(2**15), 2**15 - 1), lambda v: v,
                         st.integers(-(2**16), 2**16)),
    "bigint/DOUBLE": ("bigint", "DOUBLE", ints64, float, floats),
    "integer/FLOAT": ("integer", "FLOAT", ints32, lambda v: f32(float(v)), floats32),
    "numeric(20,6)/DECIMAL(20,6)": ("numeric(20,6)", "DECIMAL(20,6)", decimals(20, 6),
                                    lambda v: v, decimals(20, 6)),
    "numeric(10,2)/DECIMAL(14,5)": ("numeric(10,2)", "DECIMAL(14,5)", decimals(10, 2),
                                    lambda v: v, decimals(14, 5)),
    "numeric(38,10)/DECIMAL(38,10)": ("numeric(38,10)", "DECIMAL(38,10)", decimals(38, 10),
                                      lambda v: v, decimals(38, 10)),
    "numeric(18,0)/BIGINT": ("numeric(18,0)", "BIGINT", decimals(18, 0), int, ints64),
    "double/DOUBLE": ("double precision", "DOUBLE", floats, lambda v: v, floats),
    "real/FLOAT": ("real", "FLOAT", floats32, lambda v: v, floats32),
    "real/DOUBLE": ("real", "DOUBLE", floats32, lambda v: v, floats),
    "text/VARCHAR": ("text", "VARCHAR", texts, lambda v: v, texts),
    "varchar/VARCHAR": ("character varying(20)", "VARCHAR", texts.map(lambda s: s[:20]),
                        lambda v: v, texts),
    "boolean/BOOLEAN": ("boolean", "BOOLEAN", st.booleans(), lambda v: v, st.booleans()),
    "date/DATE": ("date", "DATE", dates, lambda v: v, dates),
    "date/TIMESTAMP": ("date", "TIMESTAMP", dates, _date_mid, stamps),
    "timestamp/TIMESTAMP": ("timestamp without time zone", "TIMESTAMP", stamps, lambda v: v, stamps),
    "timestamp/TIMESTAMP_NS": ("timestamp without time zone", "TIMESTAMP_NS",
                               st.datetimes(min_value=dt.datetime(1678, 1, 1),
                                            max_value=dt.datetime(2261, 12, 31)),
                               lambda v: us_of(v) * 1000, ns_range),
    "timestamptz/TIMESTAMPTZ": ("timestamp with time zone", "TIMESTAMPTZ", stamps_tz,
                                lambda v: v, stamps_tz),
    "timestamp/TIMESTAMPTZ": ("timestamp without time zone", "TIMESTAMPTZ", stamps,
                              lambda v: v.replace(tzinfo=UTC), stamps_tz),
    "timestamptz/TIMESTAMP_NS": ("timestamp with time zone", "TIMESTAMP_NS",
                                 st.datetimes(min_value=dt.datetime(1678, 1, 1),
                                              max_value=dt.datetime(2261, 12, 31),
                                              timezones=st.just(UTC)),
                                 lambda v: us_of(v) * 1000, ns_range),
    "uuid/UUID": ("uuid", "UUID", st.uuids(), lambda v: v, st.uuids()),
    "bytea/BLOB": ("bytea", "BLOB", st.binary(max_size=8), lambda v: v, st.binary(max_size=8)),
}


def _rule_duck(t: str) -> str:
    return DuckDBDialect().rule_type(t)


@pytest.fixture(scope="module")
def pg():
    import psycopg

    from lakesift.engine.sides import set_utc

    srv, uri = start_postgres()
    conn = psycopg.connect(uri, autocommit=True)
    conn.prepare_threshold = None
    set_utc(conn.cursor())
    conn.execute("SET extra_float_digits = 1")
    yield conn, uri
    conn.close()


def _duck_insert(con, duck_type: str, values) -> None:
    con.execute(f"CREATE OR REPLACE TABLE d (i INTEGER, v {duck_type})")
    if duck_type == "TIMESTAMP_NS":
        expr = "make_timestamp_ns(CAST(? AS BIGINT))"
    elif duck_type == "FLOAT":
        expr = "CAST(CAST(? AS DOUBLE) AS FLOAT)"  # values are float32: exact
    else:
        expr = "?"
    for i, v in enumerate(values):
        con.execute(f"INSERT INTO d SELECT ?, {expr}", [i, v])


def _texts(rows):
    return [tuple(r[1:]) for r in sorted(rows, key=lambda r: r[0])]


@pytest.mark.parametrize("name", sorted(PAIRS))
def test_postgres_fingerprint_follows_the_rules(pg, name):
    conn, uri = pg
    pg_type, duck_type, pg_vals, to_duck, duck_more = PAIRS[name]
    pd, dd = PostgresDialect(), DuckDBDialect()
    lt, rt = pd.rule_type(pg_type), _rule_duck(duck_type)
    plan = n.plan_column("v", n.family_of(lt), n.family_of(rt), lt, rt)

    @settings(max_examples=EXAMPLES, deadline=None,
              suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
    @given(st.lists(pg_vals, min_size=1, max_size=8), st.lists(duck_more, max_size=6),
           st.booleans())
    def check(avals, extra, with_null):
        avals = list(avals) + ([None] if with_null else [])
        bvals = [None if v is None else to_duck(v) for v in avals] + list(extra)
        conn.execute("DROP TABLE IF EXISTS fp")
        conn.execute(f"CREATE TABLE fp (i int, v {pg_type})")
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO fp VALUES (%s, %s)", list(enumerate(avals)))
        # PostgreSQL may store a value other than the one sent (real rounds to float32, a
        # timestamptz is an instant): read back what it holds, as the reference values.
        back = "CAST(v AS double precision)" if pg_type == "real" else "v"  # psycopg reads a
        # real through its shortest text, which is not the float32 value as a double
        stored = [r[0] for r in conn.execute(f"SELECT {back} FROM fp ORDER BY i").fetchall()]
        lsql = (f"SELECT i, {pd.fp_canon('v', plan.left_family, plan.left_mode, plan.left_type)}, "
                f"{pd.field(pd.canon('v', plan.left_family, plan.left_mode, plan.left_type), plan.left_mode)} "
                "FROM fp")
        ltexts = _texts(conn.execute(lsql).fetchall())
        con = duckdb.connect()
        con.execute("SET TimeZone = 'UTC'")
        _duck_insert(con, duck_type, bvals)
        rsql = (f"SELECT i, {dd.fp_canon('v', plan.right_family, plan.right_mode, plan.right_type)}, "
                f"{dd.field(dd.canon('v', plan.right_family, plan.right_mode, plan.right_type), plan.right_mode)} "
                "FROM d")
        rtexts = _texts(con.execute(rsql).fetchall())
        for i, a in enumerate(stored):
            for j, b in enumerate(bvals):
                want = rules.equal(a, b, lt, rt)
                assert (ltexts[i][0] == rtexts[j][0]) == want, (name, "scan", a, b)
                assert (ltexts[i][1] == rtexts[j][1]) == want, (name, "canonical", a, b)
        # The value as a comparison reads it into DuckDB has the same canonical text.
        _check_read(uri, con, pg_type, ltexts, plan)
        con.close()

    check()


def _check_read(uri, con, pg_type, ltexts, plan):
    from lakesift.sources.postgres import PostgresSource, column_plan

    read = column_plan("v", pg_type)
    assert read.exact and read.duck_type == plan.left_type
    src = PostgresSource("fp")
    side = src._side = _side(uri)
    try:
        side.begin_pass()
        try:
            src.fetch(con, "fetched", ["i", "v"])
        finally:
            side.end_pass()
    finally:
        src.close()
    dd = DuckDBDialect()
    canon = dd.canon("v", plan.left_family, plan.left_mode, plan.left_type)
    got = _texts(con.execute(f"SELECT i, {dd.field(canon, plan.left_mode)} FROM fetched").fetchall())
    assert [g[0] for g in got] == [t[1] for t in ltexts], pg_type


def _side(uri):
    from psycopg.conninfo import conninfo_to_dict

    from lakesift.engine.sides import PostgresSide

    d = conninfo_to_dict(uri)
    return PostgresSide("", "fp", connect_kwargs={k: v for k, v in d.items() if v})


@pytest.mark.parametrize("pg_type, duck_type", [
    ("numeric(20,6)", "DOUBLE"), ("numeric(10,2)", "FLOAT"), ("text", "BIGINT"),
    ("time without time zone", "TIME"), ("jsonb", "VARCHAR"), ("numeric", "DECIMAL(38,10)"),
    ("interval", "INTERVAL"), ("integer[]", "INTEGER[]"),
])
def test_pairs_the_scan_cannot_fingerprint_are_refused(pg_type, duck_type):
    """These never get a fingerprint: the bucket scan refuses them, and the comparison then
    reads every row (when the column can be read exactly) or refuses the column."""
    pd = PostgresDialect()
    lt, rt = pd.rule_type(pg_type), _rule_duck(duck_type)
    try:
        plan = n.plan_column("v", n.family_of(lt), n.family_of(rt), lt, rt)
    except n.NormalizeError:
        return
    assert plan.left_mode in n.EXACT_AS_FLOAT_MODES and n.family_of(lt) == n.DECIMAL
    assert not pd.exact_decimal_float
