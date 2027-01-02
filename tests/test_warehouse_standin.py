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

"""The SQL written for Redshift and Databricks, run by engines at hand and held against the rules.

Redshift's SQL runs on PostgreSQL with stand-in functions, Databricks' on a local Apache Spark with
Delta Lake (see ``warehouse_support``). That tests lake-sift's own expressions, reading and
checks. It does not test either service.

The Databricks half is skipped without pyspark, delta-spark and Java. CI does not install them, so
there it is always skipped: a green CI run says nothing about it. Run it by hand.

With LAKESIFT_TEST_REDSHIFT=1 the same tests also run against a real Redshift ("live", see
``redshift_live``). CI never does that.

LAKESIFT_WH_ORACLE_SEEDS (default 4) and LAKESIFT_WH_FP_EXAMPLES (default 4) set the amount.
"""

from __future__ import annotations

import datetime as dt
import itertools
import os
import random
import re
from decimal import Decimal

import duckdb
import pytest
from hypothesis import HealthCheck, Phase, given, settings
from hypothesis import strategies as st

import lakesift.core as core
from lakesift import diff, rules
from lakesift.engine import EngineOptions, bucket
from lakesift.engine import normalize as n
from lakesift.engine.dialects import DIALECTS, DuckDBDialect
from lakesift.engine.warehouses import DatabricksSide, RedshiftSide
from lakesift.sources.database import arrow_array
from lakesift.sources.databricks import DatabricksSource
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.redshift import RedshiftSource

import redshift_live
from engine_support import start_postgres
from test_postgres_fingerprint import PAIRS, _duck_insert, _rule_duck, _texts
from test_postgres_source import (
    COLUMNS,
    KEYS,
    _duck_sql,
    _expected,
    _only_differing_buckets,
    _parquet,
    _reported,
    _rt_duck,
    _tables,
)
from warehouse_support import DatabricksOnSpark, RedshiftOnPostgres, start_spark

SEEDS = int(os.environ.get("LAKESIFT_WH_ORACLE_SEEDS", "4"))
EXAMPLES = int(os.environ.get("LAKESIFT_WH_FP_EXAMPLES", "4"))

# PostgreSQL type of the shared pools -> the warehouse's type
_DBX = {"bigint": "bigint", "integer": "int", "smallint": "smallint", "double precision": "double",
        "real": "float", "text": "string", "boolean": "boolean", "date": "date",
        "timestamp without time zone": "timestamp_ntz", "timestamp with time zone": "timestamp",
        "bytea": "binary"}


class OnPostgres:
    name, live = "redshift", False

    def __init__(self):
        import psycopg

        self.srv, uri = start_postgres()
        self.pg = psycopg.connect(uri, autocommit=True)
        self.pg.prepare_threshold = None
        self.pg.execute("SET TIME ZONE 'UTC'")
        RedshiftOnPostgres.install(self.pg)

    @staticmethod
    def type(pg_type):
        return None if pg_type == "uuid" else pg_type

    @staticmethod
    def catalog_type(t):
        return "binary varying(1000)" if t == "bytea" else t

    def load(self, table, names, types, rows):
        self.pg.execute(f'DROP TABLE IF EXISTS public."{table}"')
        defs = ", ".join(f'"{c}" {t}' for c, t in zip(names, types))
        self.pg.execute(f'CREATE TABLE public."{table}" ({defs})')
        with self.pg.cursor() as cur:
            cur.executemany(f'INSERT INTO public."{table}" VALUES ({", ".join(["%s"] * len(names))})', rows)

    def execute(self, sql):
        return self.pg.execute(sql)

    def elsewhere(self, sql):
        import psycopg

        with psycopg.connect(self.pg.info.dsn, autocommit=True) as other:
            other.execute(sql)

    def select(self, sql):
        return RedshiftOnPostgres(self.pg).answer(sql, None)[1]

    def table(self, name):
        return 'public."' + name.replace('"', '""') + '"'

    def source(self, table):
        src = RedshiftSource(table)
        src._open = lambda: RedshiftSide(RedshiftOnPostgres(self.pg), table, label=src.label)
        return src

    def own_source(self, table):
        """On a connection of its own, as two real sources have (each in its own transaction)."""
        import psycopg

        def connect():
            pg = psycopg.connect(self.pg.info.dsn, autocommit=True)
            pg.prepare_threshold = None
            pg.execute("SET TIME ZONE 'UTC'")
            pg.execute("SET search_path = rs_shim, public")
            conn = RedshiftOnPostgres(pg)
            conn.close = pg.close
            return RedshiftSide(conn, table, label=src.label)

        src = RedshiftSource(table)
        src._open = connect
        return src


class OnSpark:
    name, live = "databricks", False

    def __init__(self, tmp):
        self.spark = start_spark(tmp)

    @staticmethod
    def type(pg_type):
        m = re.fullmatch(r"numeric\((\d+),(\d+)\)", pg_type)
        if m:
            return f"decimal({m.group(1)},{m.group(2)})"
        return "string" if pg_type.startswith("character") else _DBX.get(pg_type)

    catalog_type = staticmethod(lambda t: t)

    def _frame(self, names, types, rows):
        # by position: decimals keep their digits, timestamps are written as text and cast
        import pyspark.sql.types as T

        fields, data = [], []
        for i, t in enumerate(types):
            as_text = t in ("timestamp", "timestamp_ntz", "date") or t.startswith("decimal")
            fields.append(T.StructField(f"c{i}", T.StringType() if as_text
                                        else T._parse_datatype_string(t)))

        def cell(v, t):
            if v is None:
                return None
            if t in ("timestamp", "timestamp_ntz"):
                if v.tzinfo is not None:
                    v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
                return v.isoformat(" ") + ("+00:00" if t == "timestamp" else "")
            if t == "date" or t.startswith("decimal"):
                return f"{v:f}" if t.startswith("decimal") else v.isoformat()
            return bytearray(v) if t == "binary" else v

        for r in rows:
            data.append(tuple(cell(v, t) for v, t in zip(r, types)))
        df = self.spark.createDataFrame(data, T.StructType(fields))
        return df.selectExpr(*[f"CAST(c{i} AS {t}) AS `{c}`"
                               for i, (c, t) in enumerate(zip(names, types))])

    def load(self, table, names, types, rows, delta=True):
        df = self._frame(names, types, rows).coalesce(1)
        if delta:
            self.spark.sql(f"DROP TABLE IF EXISTS `{table}`")
            df.write.format("delta").saveAsTable(table)
        else:
            df.createOrReplaceTempView(table)

    def select(self, sql):
        return [tuple(r) for r in self.spark.sql(sql).collect()]

    def table(self, name):
        return f"`{name}`"

    def source(self, table, version=None):
        src = DatabricksSource(table, catalog="spark_catalog", schema="default", version=version)
        src._open = lambda: DatabricksSide(DatabricksOnSpark(self.spark), "spark_catalog", "default",
                                           table, version=version, label=src.label)
        return src

    own_source = source


@pytest.fixture(scope="module", params=["redshift", "databricks"] + ["live"] * redshift_live.ON)
def engine_at_hand(request, tmp_path_factory):
    if request.param == "live":
        e = redshift_live.OnRedshift()
        yield e
        e.close()
    elif request.param == "redshift":
        e = OnPostgres()
        yield e
        e.pg.close()
    else:
        e = OnSpark(tmp_path_factory.mktemp("spark"))
        yield e
        e.spark.stop()


@pytest.fixture(autouse=True)
def _no_probe(monkeypatch):
    """A live run whose self-check failed still learns what the comparisons would say."""
    if redshift_live.ON and redshift_live.NO_PROBE:
        monkeypatch.setattr(RedshiftSide, "probe", lambda self, families: None)


def _rt(e, t):
    return DIALECTS[e.name].rule_type(e.catalog_type(t))


def _native(e, values, t):
    """The values as this type holds them (a float32 column rounds, CHAR drops its padding)."""
    if e.live:
        values = [v if e.holds(v, t) else 1.5 for v in values]
    if t == "real" or t == "float":
        import struct

        return [None if v is None else struct.unpack("f", struct.pack("f", v))[0] for v in values]
    return values


@pytest.mark.parametrize("name", sorted(PAIRS))
def test_fingerprint_follows_the_rules(engine_at_hand, name):
    """Texts are equal exactly when the values are equal by the rules, and a value read the way
    a comparison reads it is the same value."""
    e = engine_at_hand
    pg_type, duck_type, vals, to_duck, more = PAIRS[name]
    t = e.type(pg_type)
    if t is None:
        pytest.skip("no such type")
    wd, dd = DIALECTS[e.name], DuckDBDialect()
    ct = e.catalog_type(t)
    lt, rt = wd.rule_type(ct), _rule_duck(duck_type)
    plan = n.plan_column("v", n.family_of(lt), n.family_of(rt), lt, rt)
    read = e.source("x").column_plan("v", ct)
    assert read.exact and read.duck_type == lt
    many = 40 if e.name == "databricks" else 10

    # live: a failure is reported as found; making it smaller would take many paid queries
    @settings(max_examples=EXAMPLES, deadline=None, database=None,
              phases=[Phase.generate] if e.live else tuple(Phase),
              suppress_health_check=list(HealthCheck))
    @given(st.lists(vals, min_size=many // 2, max_size=many), st.lists(more, max_size=many // 2))
    def check(avals, extra):
        avals = _native(e, list(avals), t) + [None]
        bvals = [None if v is None else to_duck(v) for v in avals] + list(extra)
        kw = {"delta": False} if e.name == "databricks" else {}
        e.load("fp", ["i", "v"], ["integer" if e.name == "redshift" else "int", t],
               list(enumerate(avals)), **kw)
        q = wd.quote("v")
        ltext = _texts(e.select(
            f"SELECT i, {wd.fp_canon(q, plan.left_family, plan.left_mode, plan.left_type)}, "
            f"{wd.field(wd.fp_canon(q, plan.left_family, plan.left_mode, plan.left_type), plan.left_mode, True)}, "
            f"{read.select} FROM {e.table('fp')}"))
        con = duckdb.connect()
        con.execute("SET TimeZone = 'UTC'")
        _duck_insert(con, duck_type, bvals)
        canon = dd.fp_canon("v", plan.right_family, plan.right_mode, plan.right_type)
        rtext = _texts(con.execute(
            f"SELECT i, {canon}, {dd.field(canon, plan.right_mode, True)} FROM d").fetchall())
        for i, a in enumerate(avals):
            for j, b in enumerate(bvals):
                want = rules.equal(a, b, lt, rt)
                assert (ltext[i][0] == rtext[j][0]) == want, (name, "scan", a, b, ltext[i], rtext[j])
                assert (ltext[i][1] == rtext[j][1]) == want, (name, "field", a, b)
        arr = arrow_array(read.arrow, read.duck_type, [x[2] for x in ltext])  # noqa: F841
        import pyarrow as pa

        got = pa.table({"i": list(range(len(arr))), "v": arr})  # noqa: F841 - read by DuckDB
        own = dd.fp_canon("v", plan.left_family, plan.left_mode, plan.left_type)
        back = con.execute(f"SELECT i, {own} FROM (SELECT i, CAST(v AS {read.duck_type}) AS v FROM got)")
        assert [x[0] for x in _texts(back.fetchall())] == [x[0] for x in ltext], name
        con.close()

    check()


@pytest.mark.parametrize("seed", range(SEEDS * len(KEYS)))
def test_diff_follows_the_rules(engine_at_hand, tmp_path, monkeypatch, seed):
    e = engine_at_hand
    rng = random.Random(5000 + seed)
    lkt, rkt, lpool, rpool = KEYS[seed % len(KEYS)]
    if e.type(lkt) is None:
        pytest.skip("no such key type")
    usable = sorted(c for c in COLUMNS if e.type(COLUMNS[c][0]) is not None)
    cols = rng.sample(usable, rng.choice([1, 2, 3, rng.randint(1, len(usable))]))
    types = {c: e.type(COLUMNS[c][0]) for c in cols}
    dkt = {c: COLUMNS[c][1] for c in cols}
    lrule = {c: _rt(e, types[c]) for c in cols}
    rrule = {c: _rt_duck(dkt[c]) for c in cols}
    kt = e.type(lkt)
    left, right = _tables(rng, _rt(e, kt), _rt_duck(rkt), lpool, rpool, cols, lrule, rrule,
                          {c: COLUMNS[c][2] for c in cols}, {c: COLUMNS[c][3] for c in cols})
    e.load("ora", ["k"] + cols, [kt] + [types[c] for c in cols],
           [[r[c] for c in ["k"] + cols] for r in left])
    path = _parquet(tmp_path / "r.parquet", _duck_sql(right, cols, rkt, dkt))
    want = _expected(left, right, cols, _rt(e, kt), _rt_duck(rkt), lrule, rrule)
    _only_differing_buckets(monkeypatch, rng)
    for engine in ("bucket", "sql"):
        with diff(e.source("ora"), ParquetSource(path), key=["k"], engine=engine) as res:
            got = _reported(res, left, right, _rt(e, kt), _rt_duck(rkt))
            info = res.engine
        assert want[2] - got[2] == set(), f"{engine}: reported equal, but the values differ"
        assert got[:2] == want[:2], f"{engine}: wrong added/removed keys"
        assert got[2] - want[2] == set(), f"{engine}: reported changed, but the values are equal"
        if engine == "bucket" and not ({"dec_d", "tm"} & set(cols)):
            assert info["used"] == "bucket", info


def _columns_for_alone(e):
    return [c for c in COLUMNS if c not in ("dec_d", "tm") and e.type(COLUMNS[c][0])]


@pytest.mark.parametrize("col", sorted(c for c in COLUMNS if c not in ("dec_d", "tm")))
def test_every_value_pair_alone_in_its_bucket(engine_at_hand, tmp_path, monkeypatch, col):
    """One value pair per row, every row alone in its bucket: only the checksums decide."""
    import lakesift.engine as engine

    e = engine_at_hand
    if col not in _columns_for_alone(e):
        pytest.skip("no such type")
    pg_type, dkt, lpool, rpool = COLUMNS[col]
    t = e.type(pg_type)
    pairs = [(a, b) for a in lpool for b in rpool]
    options = engine.EngineOptions
    monkeypatch.setattr(engine, "EngineOptions", lambda **kw: options(buckets=65521, **kw))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    e.load("alone", ["k", col], ["bigint", t], [[i, a] for i, (a, _) in enumerate(pairs)])
    path = _parquet(tmp_path / "r.parquet",
                    _duck_sql([{"k": i, col: b} for i, (_, b) in enumerate(pairs)], [col], "BIGINT", {col: dkt}))
    want = {i for i, (a, b) in enumerate(pairs) if not rules.equal(a, b, _rt(e, t), _rt_duck(dkt))}
    with diff(e.source("alone"), ParquetSource(path), key=["k"]) as res:
        got = {c.key["k"] for c in res.changed_cells}
        info = res.engine
    assert info["used"] == "bucket" and info["rows_compared"] == "differing buckets", info
    assert got == want
    assert info["database"]["left"]["rows_read"] == len(want)


def test_long_text_is_compared_in_full(engine_at_hand, tmp_path):
    """Two 60,000-byte texts in one row (together past Redshift's 65535 bytes), one of them
    different in its last character."""
    e = engine_at_hand
    text = "text"
    a, b = "x" * 60_000, "\u00e9" * 30_000
    names, types = ["k", "a", "b"], ["bigint", e.type(text), e.type(text)]
    e.load("wide", names, types, [[1, a, b], [2, a, b], [3, None, ""]])
    path = _parquet(tmp_path / "r.parquet", _duck_sql(
        [{"k": 1, "a": a, "b": b}, {"k": 2, "a": a, "b": b[:-1] + "e"}, {"k": 3, "a": None, "b": ""}],
        ["a", "b"], "BIGINT", {"a": "VARCHAR", "b": "VARCHAR"}))
    with diff(e.source("wide"), ParquetSource(path), key=["k"]) as res:
        assert [(c.key["k"], c.column) for c in res.changed_cells] == [(2, "b")]
        assert res.engine["used"] == "bucket"


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_trailing_spaces_of_text_count(engine_at_hand, tmp_path, monkeypatch, engine):
    """'ab  ' and 'ab' are different texts (in Redshift's own = they are equal); only the padding
    of CHAR(n) is not part of the value."""
    e = engine_at_hand
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1)
    char = "character(4)" if e.name == "redshift" else "string"
    e.load("sp", ["k", "s", "c"], ["bigint", e.type("text"), char], [[1, "ab  ", "ab"], [2, "ab", "ab"]])
    path = _parquet(tmp_path / "r.parquet", _duck_sql(
        [{"k": 1, "s": "ab", "c": "ab"}, {"k": 2, "s": "ab", "c": "ab"}], ["s", "c"], "BIGINT",
        {"s": "VARCHAR", "c": "VARCHAR"}))
    with diff(e.source("sp"), ParquetSource(path), key=["k"], engine=engine) as res:
        assert [(c.key["k"], c.column) for c in res.changed_cells] == [(1, "s")]


def test_names_with_quotes_and_injection(engine_at_hand, tmp_path):
    e = engine_at_hand
    if e.name == "databricks":
        pytest.skip("the local metastore refuses such table names; see the offline tests")
    evil = 'c"; DROP TABLE victim; --?%s'
    bad, victim = 't"; DROP TABLE victim; --', e.table("victim")
    for name in (bad, "victim"):
        e.execute(f"DROP TABLE IF EXISTS {e.table(name)}")
    e.execute(f"CREATE TABLE {victim} (a int)")
    e.execute(f'CREATE TABLE {e.table(bad)} AS SELECT 1::bigint AS k, 5 AS "' + evil.replace('"', '""') + '"')
    ident = '"' + evil.replace('"', '""') + '"'
    path = _parquet(tmp_path / "r.parquet", f"SELECT 1::BIGINT AS k, 6 AS {ident}")
    with diff(e.source(bad), ParquetSource(path), key=["k"]) as res:
        assert [c.column for c in res.changed_cells] == [evil]
    assert [tuple(r) for r in e.execute(f"SELECT count(*) FROM {victim}")] == [(0,)]


def test_columns_that_differ_only_in_case(engine_at_hand, tmp_path):
    """Redshift folds quoted names unless told not to: "a" would be read for "A" too."""
    e = engine_at_hand
    if e.name == "databricks":
        pytest.skip("its column names have no case")
    e.load("twins", ["k", "a", "A"], ["bigint", "integer", "integer"], [[1, 5, 6]])
    left = e.own_source("twins")
    try:
        assert [c.name for c in left.column_reads()] == ["k", "a", "A"]
        side = left.side()
        side.begin_pass()
        assert side.run(f"SELECT * FROM {side.source_sql()}", scan=False) == [(1, 5, 6)]
    finally:
        left.close()
    e.load("upper", ["k", "Mixed"], ["bigint", "integer"], [[1, 5]])
    path = _parquet(tmp_path / "r.parquet", 'SELECT 1::BIGINT AS k, 6 AS "Mixed"')
    with diff(e.own_source("upper"), ParquetSource(path), key=["k"]) as res:
        assert [c.column for c in res.changed_cells] == ["Mixed"]


def test_databricks_reads_the_version_it_pinned(engine_at_hand, tmp_path):
    e = engine_at_hand
    if e.name != "databricks":
        pytest.skip("Delta versions")
    e.load("ver", ["k", "v"], ["bigint", "int"], [[1, 1], [2, 2]])
    path = _parquet(tmp_path / "r.parquet", "SELECT * FROM (VALUES (1::BIGINT, 1), (2, 2)) t(k, v)")
    src = e.source("ver")
    src.column_reads()  # the version is fixed here
    e.spark.sql("INSERT INTO ver VALUES (3, 3)")
    with diff(src, ParquetSource(path), key=["k"]) as res:
        assert res.is_empty()
        assert res.engine["database"]["left"]["snapshot"]["version"] == 0
    with diff(e.source("ver"), ParquetSource(path), key=["k"]) as res:
        assert res.summary()["removed"] == 1
    with diff(e.source("ver", version=0), e.source("ver", version=1), key=["k"]) as res:
        assert (res.summary()["added"], res.summary()["removed"]) == (1, 0)


def test_redshift_table_cannot_be_truncated_during_the_read(engine_at_hand):
    """The first SELECT of the transaction holds the table's lock (PostgreSQL's here)."""
    e = engine_at_hand
    if e.name != "redshift" or e.live:
        pytest.skip("locks; the service's are in test_redshift_live")
    import psycopg

    e.load("busy", ["k"], ["bigint"], [[1]])
    side = e.source("busy").side()
    side.begin_pass()
    try:
        with psycopg.connect(e.pg.info.dsn, autocommit=True) as other:
            other.execute("SET lock_timeout = '300ms'")
            with pytest.raises(psycopg.errors.LockNotAvailable):
                other.execute("TRUNCATE public.busy")
        assert side.count_rows() == 1
        side.confirm()
    finally:
        side.end_pass()


# -- explanations and input checks ------------------------------------------------------------------


def _cli(monkeypatch, sources):
    """Operands named in ``sources`` are those tables; any other is a file."""
    import lakesift.cli as cli

    monkeypatch.setattr(cli, "_source", lambda spec, **kw: (
        sources[spec]() if spec in sources else ParquetSource(spec)))


@pytest.mark.parametrize("sides", ["left", "right", "both"])
@pytest.mark.parametrize("seed", range(max(4, SEEDS)))
def test_the_same_explanations(engine_at_hand, tmp_path, monkeypatch, seed, sides):
    """`lakesift.explain` against the count in Python, as for files and PostgreSQL."""
    import test_explain as te

    e = engine_at_hand
    types, left, right = te._tables(3000 + seed)
    monkeypatch.setattr(core, "_BUCKET_ROWS", random.Random(seed).choice([1, 2, 5]))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    twin = {"TIMESTAMP_NS": "TIMESTAMP", "TIMESTAMP_S": "TIMESTAMP"}  # no such type there
    types = {c: (twin.get(a, a), twin.get(b, b)) for c, (a, b) in types.items()}
    pg = {**te.PG, "TIMESTAMP": "timestamp without time zone",
          "TIMESTAMP WITH TIME ZONE": "timestamp with time zone"}
    specs, sources = [], {}
    for j, (name, rows) in enumerate((("left", left), ("right", right))):
        ts = {c: t[j] for c, t in types.items()}
        if sides not in (name, "both"):
            specs.append(te._parquet(tmp_path / f"{name}.parquet", te._sql(rows, ts)))
            continue
        table = f"ex_{name}"
        e.load(table, ["k", *ts], [e.type(pg.get(t, t.replace("DECIMAL", "numeric")))
                                   for t in ("VARCHAR", *ts.values())],
               [[v.replace(tzinfo=dt.timezone.utc) if ts.get(c, "").endswith("ZONE") and v else v
                 for c, v in ((c, r[c]) for c in ("k", *ts))] for r in rows])
        sources[table] = lambda table=table: e.own_source(table)
        specs.append(table)
    _cli(monkeypatch, sources)
    te._check_both_engines(specs, types, left, right, sides)


@pytest.mark.parametrize("sides", ["left", "right", "both"])
@pytest.mark.parametrize("seed", range(max(8, SEEDS)))
def test_options_follow_the_model(engine_at_hand, tmp_path, monkeypatch, seed, sides):
    """The options that leave rows out (`lakesift.options`), as for files and PostgreSQL."""
    import test_options as to

    e = engine_at_hand
    o, left, right, lt, rt, yes = to._tables(4000 + seed)
    monkeypatch.setattr(core, "_BUCKET_ROWS", random.Random(seed).choice([1, 2, 5]))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    pg = {**to.PG, "TIMESTAMP": "timestamp without time zone"}
    specs, sources = [], {}
    for name, rows, types in (("left", left, lt), ("right", right, rt)):
        names = {"a": "a_old"} if name == "left" and o["rename"] else {}
        if sides not in (name, "both"):
            specs.append(to._parquet(tmp_path / f"{name}.parquet", to._sql(rows, types, names)))
            continue
        table = f"op_{name}"
        e.load(table, [names.get(c, c) for c in types], [e.type(pg[t]) for t in types.values()],
               [[r[c] for c in types] for r in rows])
        sources[table] = lambda table=table: e.own_source(table)
        specs.append(table)
    _cli(monkeypatch, sources)
    to._compare(specs, o, left, right, yes)


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_a_write_during_the_read_is_not_seen_and_is_no_error(engine_at_hand, tmp_path, monkeypatch, engine):
    """Rows added after the first query: the snapshot or version compared is the earlier one, so
    the inputs count as unchanged and the run ends with 0."""
    import json

    from typer.testing import CliRunner

    from lakesift.cli import app

    e = engine_at_hand
    e.load("moving", ["k", "v"], ["bigint", e.type("integer")], [[i, i] for i in range(20)])
    path = _parquet(tmp_path / "r.parquet", "SELECT i::BIGINT AS k, i::INTEGER AS v FROM range(20) t(i)")
    cls = RedshiftSource if e.name == "redshift" else DatabricksSource
    wrote, count = [], cls.count_rows

    def count_rows(self):
        if not wrote:
            wrote.append(1)
            if e.name == "redshift":
                e.elsewhere(f"INSERT INTO {e.table('moving')} VALUES (99, 99)")
            else:
                e.spark.sql("INSERT INTO moving VALUES (99, 99)")
        return count(self)

    monkeypatch.setattr(cls, "count_rows", count_rows)
    _cli(monkeypatch, {"db": lambda: e.own_source("moving")})
    run = lambda: CliRunner().invoke(app, ["db", path, "-k", "k", "--json", "--engine", engine])  # noqa: E731
    r = run()
    assert wrote and r.exit_code == 0, r.stdout + r.stderr
    assert json.loads(r.stdout)["inputs"]["status"] == "unchanged" and "not checked" not in r.stderr
    r = run()  # a new comparison sees the row
    assert r.exit_code == 1 and json.loads(r.stdout)["summary"]["removed"] == 1


# -- the row hash: what the bucket sums must not hide -------------------------------------------------

_ONE = 2**64 + 1  # both 64-bit halves are 1
_D = Decimal
HASHED = {  # values that all differ; 128-bit ones with equal halves, texts that a collation merges
    "numeric(38,0)": [_D(v) for v in (0, 1, -1, _ONE, -_ONE, 2**64, 2**63)],
    "numeric(38,2)": [_D(v) for v in ("0.00", "-0.01", "0.01", "1.00", "184467440737095516.17")],
    "bigint": [0, -1, 1, 2**63 - 1, -(2**63)],
    "double precision": [0.0, 1.0, -1.0, 5e-324, 0.1, 0.30000000000000004, float("inf")],
    "text": ["", "a", "A", "a ", "N", "NULL", "'", "a','a", "\u00e9", "e\u0301"],
    "bytea": [b"", b"\x00", b"\x00\x00", b"a", b"A"],
    "boolean": [True, False],
    "date": [dt.date(1970, 1, 1), dt.date(1969, 12, 31), dt.date(1, 1, 1)],
    "timestamp without time zone": [dt.datetime(1970, 1, 1), dt.datetime(1970, 1, 1, 0, 0, 0, 1),
                                    dt.datetime(1969, 12, 31, 23, 59, 59, 999999)],
}


def _pool(e, typ):
    return [v for v in HASHED[typ] if not e.live or e.holds(v, typ)]


@pytest.mark.parametrize("typ", HASHED)
def test_the_row_hash_has_no_per_column_parts(engine_at_hand, typ):
    """Rows (a, x), (b, y) that trade values become (a, y), (b, x): their hashes must not add up
    (or XOR) to the same, and every two rows need different hashes."""
    e = engine_at_hand
    pool = _pool(e, typ) + [None]
    n_ = len(pool)
    e.load("rh", ["id", "p", "q"], ["bigint", e.type(typ), e.type(typ)],
           [[i * n_ + j, a, b] for i, a in enumerate(pool) for j, b in enumerate(pool)])
    src = e.own_source("rh")
    side = src.side()
    try:
        side.columns()
        kp, cp, _, _ = bucket._plans(side, side, ["p"], ["q"], ())
        sql = bucket._SideSQL(side, ["p"], kp, cp, left=True, strategy="portable",
                              digest=bucket._digest_text(side, side, kp + cp))
        text = f"SELECT id, {side.dialect.hex64('md5(' + sql.full_text + ')')} FROM {side.source_sql()}"
        assert side.dialect.hex64("__rh") in sql.scan_sql(1, True)  # the scan hashes the same way
        h = {int(i): int(v) for i, v in e.select(text)}
    finally:
        src.close()
    assert len(h) == len(set(h.values())) == n_ * n_
    for a, b in itertools.combinations(range(n_), 2):
        for x, y in itertools.combinations(range(n_), 2):
            r, s, t, u = (h[i * n_ + j] for i, j in ((a, x), (b, y), (a, y), (b, x)))
            assert r + s != t + u and r ^ s ^ t ^ u != 0, (pool[a], pool[b], pool[x], pool[y])


@pytest.mark.parametrize("typ", HASHED)
def test_two_tables_of_the_same_types_in_one_bucket(engine_at_hand, typ):
    """Both sides on one service with the same types: still the md5 of the exact row text, never
    the service's own hash function. Everything is in one bucket, so nothing else can tell."""
    e, rng = engine_at_hand, random.Random(typ)
    pool = _pool(e, typ) + [None]
    t = e.type(typ)
    for kind in ("none", "cell", "swap rows", "swap columns"):
        left = [[i, rng.randrange(len(pool)), rng.randrange(len(pool))] for i in range(6)]
        left[0][1:], left[1][1:] = [0, 1], [1, 0]  # a swap always changes something
        right = [list(r) for r in left]
        if kind == "cell":
            right[2][1] = (right[2][1] + 1) % len(pool)
        elif kind == "swap rows":
            right[0][2], right[1][2] = right[1][2], right[0][2]
        elif kind == "swap columns":
            right[0][1:] = right[0][:0:-1]
        for name, rows in (("same_l", left), ("same_r", right)):
            e.load(name, ["id", "v", "w"], ["bigint", t, t], [[i, pool[v], pool[w]] for i, v, w in rows])
        a, b = e.own_source("same_l"), e.own_source("same_r")
        try:
            scan = bucket.scan_buckets(a.side(), b.side(), ["id"], options=EngineOptions(buckets=1))
        finally:
            a.close()
            b.close()
        assert scan.fingerprint == "portable"
        assert bool(scan.differing) == (left != right) == (kind != "none"), kind


@pytest.mark.parametrize("typ", ["numeric(38,0)", "text", "bytea"])
def test_different_keys_are_not_duplicates(engine_at_hand, tmp_path, typ):
    e, pool = engine_at_hand, HASHED[typ]
    e.load("dk", ["k", "v"], [e.type(typ), "bigint"], [[v, i] for i, v in enumerate(pool)])
    with diff(e.own_source("dk"), e.own_source("dk"), key=["k"], engine="bucket") as res:
        assert res.is_empty() and res.engine["used"] == "bucket"


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_a_collation_that_ignores_case_does_not_hide_a_change(engine_at_hand, tmp_path, monkeypatch, engine):
    """The text is compared by its md5, so 'a' and 'A' differ whatever the column's collation says
    (here PostgreSQL's; the stand-in for COLLATE() does nothing)."""
    e = engine_at_hand
    if e.live:
        pytest.skip("in test_redshift_live")
    if e.name != "redshift":
        pytest.skip("Delta Lake 4.0 stores no such column; its refusal is in the offline tests")
    import psycopg

    path = _parquet(tmp_path / "r.parquet", "SELECT * FROM (VALUES ('x', 'A'), ('X', 'same')) t(k, v)")
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1000)
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    try:
        e.pg.execute("CREATE COLLATION IF NOT EXISTS public.lsr_wh_ci (provider = icu, "
                     "locale = 'und-u-ks-level2', deterministic = false)")
    except psycopg.Error as err:
        pytest.skip(f"this server has no ICU collations: {err}")
    ci = "text COLLATE public.lsr_wh_ci"
    e.load("ci", ["k", "v"], [ci, ci], [["x", "a"], ["X", "same"]])
    with diff(e.own_source("ci"), ParquetSource(path), key=["k"], engine=engine) as res:
        assert [(c.key["k"], c.column) for c in res.changed_cells] == [("x", "v")]
        assert res.summary()["added"] == res.summary()["removed"] == 0
        assert res.engine["used"] == engine
