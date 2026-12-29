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

"""``postgres:`` sources against a real (embedded) PostgreSQL server.

* A random oracle: synthetic tables with awkward values in PostgreSQL and in Parquet (or in a
  second PostgreSQL table), compared with ``--engine bucket`` and ``--engine sql``; both must
  report exactly the added, removed and changed cells that :func:`lakesift.rules.equal` finds.
  LAKESIFT_PG_ORACLE_SEEDS sets the number of seeds (default 12).
* Reading: only the rows of differing buckets are read; the scan and the read see one snapshot;
  two tables on one server share a snapshot; the session is read-only and needs only SELECT.
* Every way the comparison cannot be trusted ends with exit 2 and a reason, never exit 0.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import random
import re
import struct
import unicodedata
import uuid
from decimal import Decimal

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import diff, rules
from lakesift.cli import app
from lakesift.engine.dialects import PostgresDialect
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.postgres import PostgresSource

from engine_support import pg_env, start_postgres

psycopg = pytest.importorskip("psycopg")
SEEDS = int(os.environ.get("LAKESIFT_PG_ORACLE_SEEDS", "12"))
runner = CliRunner()
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
UTC = dt.timezone.utc
P53 = 2**53
NAN = math.nan
D = Decimal
CAFE = "caf\u00e9"
CAFE_NFD = unicodedata.normalize("NFD", CAFE)
EPOCH = dt.datetime(1970, 1, 1)
T0 = dt.datetime(2024, 1, 1)
OLD = dt.datetime(1500, 3, 1)


def f32(v: float) -> float:
    return struct.unpack("f", struct.pack("f", v))[0]


def us_of(t: dt.datetime) -> int:
    t = t.astimezone(UTC).replace(tzinfo=None) if t.tzinfo else t
    d = t - EPOCH
    return (d.days * 86_400 + d.seconds) * 10**6 + d.microseconds


NS0 = us_of(T0) * 1000


@pytest.fixture(scope="module")
def server():
    srv, uri = start_postgres()
    yield uri


@pytest.fixture
def pg(server, monkeypatch):
    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    for k in ("PGSERVICE", "PGPASSWORD", "PGOPTIONS"):
        monkeypatch.delenv(k, raising=False)
    conn = psycopg.connect(server, autocommit=True)
    conn.prepare_threshold = None
    conn.execute("SET TIME ZONE 'UTC'")
    yield conn
    conn.close()


def _run(args):
    r = runner.invoke(app, args)
    return r.exit_code, _ANSI.sub("", r.stdout), _ANSI.sub("", r.stderr)


def _parquet(path, sql: str) -> str:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


# -- the random oracle ----------------------------------------------------------------------------

# column -> (PostgreSQL type, DuckDB type, PostgreSQL pool, DuckDB pool)
COLUMNS = {
    "i_d": ("bigint", "DOUBLE", [P53 - 1, P53, P53 + 1, -(P53 + 1), 0, 3, None],
            [float(P53), float(P53 + 2), 3.0, -0.0, NAN, 0.5, None]),
    "i_b": ("integer", "BIGINT", [0, -5, 2**31 - 1, -(2**31), None], [0, -5, 2**31 - 1, 2**31, None]),
    "dec_d": ("numeric(20,18)", "DOUBLE", [D("0.1"), D("0.100000000000000006"), D("1.5"), None],
              [0.1, 0.1 + 2**-56, 1.5, NAN, None]),
    "dec_dec": ("numeric(10,2)", "DECIMAL(5,1)", [D("2.50"), D("2.55"), D("-0.00"), D("1234.50"), None],
                [D("2.5"), D("2.6"), D("0.0"), D("1234.5"), None]),
    "dec_big": ("numeric(38,10)", "DECIMAL(38,10)",
                [D("9999999999999999999999999999.9999999999"), D("-1.0000000001"), D("0"), None],
                [D("9999999999999999999999999999.9999999999"), D("-1.0000000001"), D("-1.0000000002"),
                 D("0"), None]),
    "f": ("double precision", "DOUBLE", [0.0, -0.0, NAN, math.inf, -math.inf, 1.5, 0.1, None],
          [0.0, -0.0, NAN, math.inf, -math.inf, 1.5, 0.1 + 2**-56, None]),
    "r": ("real", "FLOAT", [f32(0.1), 1.5, NAN, -0.0, None], [f32(0.1), 1.5, NAN, 0.0, None]),
    "r_d": ("real", "DOUBLE", [f32(0.1), 1.5, None], [0.1, f32(0.1), 1.5, None]),
    "d_ts": ("date", "TIMESTAMP", [dt.date(2024, 1, 1), dt.date(1500, 3, 1), dt.date(1969, 12, 31), None],
             [T0, T0 + dt.timedelta(microseconds=1), OLD, dt.datetime(1969, 12, 31), None]),
    "ts_ns": ("timestamp without time zone", "TIMESTAMP_NS",
              [T0, T0 + dt.timedelta(microseconds=1), dt.datetime(1969, 12, 31, 23, 59, 59, 999999), None],
              [NS0, NS0 + 1, NS0 + 1000, -1000, -1, None]),
    "tz_ns": ("timestamp with time zone", "TIMESTAMP_NS", [T0.replace(tzinfo=UTC), None], [NS0, NS0 + 1, None]),
    "ts_tz": ("timestamp without time zone", "TIMESTAMPTZ", [T0, OLD, None],
              [T0.replace(tzinfo=UTC), OLD.replace(tzinfo=UTC), None]),
    "tz": ("timestamp with time zone", "TIMESTAMPTZ",
           [T0.replace(tzinfo=UTC), dt.datetime(2024, 1, 1, 9, tzinfo=dt.timezone(dt.timedelta(hours=9))), None],
           [T0.replace(tzinfo=UTC), (T0 + dt.timedelta(microseconds=1)).replace(tzinfo=UTC), None]),
    "s": ("text", "VARCHAR", ["", None, CAFE, CAFE_NFD, "a", "N", "'", ",", "a,b", "NULL"],
          ["", None, CAFE, CAFE_NFD, "a", "A", "N", "'", ",", "a,b", "NULL"]),
    "c": ("character(4)", "VARCHAR", ["ab", "abcd", None], ["ab", "ab  ", "abcd", None]),
    "dd": ("date", "DATE", [dt.date(1500, 1, 1), dt.date(1582, 10, 4), dt.date(1582, 10, 15),
                            dt.date(1, 1, 1), dt.date(9999, 12, 31), None],
           [dt.date(1500, 1, 1), dt.date(1582, 10, 4), dt.date(1582, 10, 15), dt.date(1, 1, 1),
            dt.date(1, 1, 2), None]),
    "b": ("boolean", "BOOLEAN", [True, False, None], [True, False, None]),
    "u": ("uuid", "UUID", [uuid.UUID(int=1), uuid.UUID(int=2**128 - 1), None],
          [uuid.UUID(int=1), uuid.UUID(int=2**128 - 1), uuid.UUID(int=3), None]),
    "bt": ("bytea", "BLOB", [b"", b"\x00\xff", b"N", b"a,b", None], [b"", b"\x00\xff", b"N", b"a,c", None]),
    "tm": ("time without time zone", "TIME", [dt.time(10, 0), dt.time(0, 0, 0, 1), None],
           [dt.time(10, 0), dt.time(0, 0, 0, 2), None]),
}

# key type pairs and their pools
KEYS = [
    ("integer", "BIGINT", list(range(-3, 25)), list(range(-3, 25))),
    ("bigint", "DOUBLE", [P53 + d for d in range(-3, 4)] + [0, 5], [float(P53 + d) for d in range(-3, 4)] + [0.0, 5.0, 0.5]),
    ("text", "VARCHAR", ["", CAFE, CAFE_NFD, "N", "a", "A", "'", "a,b", "a'b"], ["", CAFE, CAFE_NFD, "N", "a", "A", "'", "a,b", "a'b"]),
    ("date", "TIMESTAMP", [dt.date(2024, 1, d) for d in range(1, 9)], [dt.datetime(2024, 1, d) for d in range(1, 9)] + [dt.datetime(2024, 1, 2, 0, 0, 0, 1)]),
    ("uuid", "UUID", [uuid.UUID(int=i) for i in range(8)], [uuid.UUID(int=i) for i in range(2, 10)]),
    ("numeric(12,3)", "DECIMAL(12,3)", [D(i) / 8 for i in range(12)], [D(i) / 8 for i in range(4, 16)]),
    ("timestamp without time zone", "TIMESTAMP_NS", [T0 + dt.timedelta(microseconds=d) for d in range(6)],
     [NS0 + d for d in (0, 1, 1000, 2000, 2001, 5000)]),
]

# PostgreSQL against PostgreSQL: (left type, right type) for columns, drawn from the pools above
PG_PAIRS = {
    "i_b": ("integer", "bigint"), "dec_dec": ("numeric(10,2)", "numeric(12,4)"),
    "f": ("double precision", "double precision"), "r_d": ("real", "double precision"),
    "ts_tz": ("timestamp without time zone", "timestamp with time zone"),
    "s": ("text", "character varying(20)"), "dd": ("date", "date"), "u": ("uuid", "uuid"),
    "bt": ("bytea", "bytea"), "b": ("boolean", "boolean"), "tm": ("time without time zone", "time without time zone"),
}


def _rt_pg(t: str) -> str:
    return PostgresDialect().rule_type(t)


def _rt_duck(t: str) -> str:
    return "TIMESTAMP WITH TIME ZONE" if t == "TIMESTAMPTZ" else t


def _eq(a, b, ta, tb) -> bool:
    if isinstance(a, dt.time) or isinstance(b, dt.time):
        return a == b
    return rules.equal(a, b, ta, tb)


def _unique(values, t):
    out = []
    for v in values:
        if not any(_eq(v, w, t, t) for w in out):
            out.append(v)
    return out


def _tables(rng, lkt, rkt, lpool, rpool, cols, ltypes, rtypes, lpools, rpools):
    lkeys = _unique(rng.sample(lpool, rng.randint(1, len(lpool))), lkt)
    rkeys = _unique(rng.sample(rpool, rng.randint(1, len(rpool))), rkt)
    left = [{"k": k, **{c: rng.choice(lpools[c]) for c in cols}} for k in lkeys]
    right = []
    for k in rkeys:
        mate = next((r for r in left if _eq(r["k"], k, lkt, rkt)), None)
        row = {"k": k}
        for c in cols:
            same = [v for v in rpools[c] if mate is not None and _eq(mate[c], v, ltypes[c], rtypes[c])]
            row[c] = rng.choice(same) if same and rng.random() < 0.6 else rng.choice(rpools[c])
        right.append(row)
    return left, right


def _expected(left, right, cols, lkt, rkt, ltypes, rtypes):
    removed, added, cells = set(), set(), set()
    for i, lr in enumerate(left):
        j = next((j for j, rr in enumerate(right) if _eq(lr["k"], rr["k"], lkt, rkt)), None)
        if j is None:
            removed.add(i)
            continue
        for c in cols:
            if not _eq(lr[c], right[j][c], ltypes[c], rtypes[c]):
                cells.add((i, c))
    for j, rr in enumerate(right):
        if not any(_eq(lr["k"], rr["k"], lkt, rkt) for lr in left):
            added.add(j)
    return removed, added, cells


def _pg_table(conn, name, rows, cols, key_type, types):
    conn.execute(f'DROP TABLE IF EXISTS "{name}"')
    defs = ", ".join([f"k {key_type}"] + [f'"{c}" {types[c]}' for c in cols])
    conn.execute(f'CREATE TABLE "{name}" ({defs})')
    names = ["k"] + cols
    with conn.cursor() as cur:
        cur.executemany(f'INSERT INTO "{name}" VALUES ({", ".join(["%s"] * len(names))})',
                        [[r[n] for n in names] for r in rows])
    conn.execute(f'ANALYZE "{name}"')


def _duck_literal(v, t):
    if v is None:
        return f"CAST(NULL AS {t})"
    if t in ("DOUBLE", "FLOAT"):
        return f"CAST('{repr(v)}' AS {t})"
    if t == "BOOLEAN":
        return "true" if v else "false"
    if t == "VARCHAR":
        return "'" + v.replace("'", "''") + "'"
    if t == "BLOB":
        return "from_hex('" + v.hex() + "')"
    if t == "TIMESTAMP":
        return f"make_timestamp(CAST({us_of(v)} AS BIGINT))"
    if t == "TIMESTAMPTZ":
        return f"CAST(make_timestamp(CAST({us_of(v)} AS BIGINT)) AS TIMESTAMPTZ)"
    if t == "TIMESTAMP_NS":
        return f"make_timestamp_ns(CAST({v} AS BIGINT))"
    if isinstance(v, Decimal):
        return f"CAST('{v:f}' AS {t})"
    return f"CAST('{v}' AS {t})"


def _duck_sql(rows, cols, key_type, types):
    names = ["k"] + cols
    tps = [key_type] + [types[c] for c in cols]
    if not rows:
        first = ", ".join(f"{_duck_literal(None, t)} AS {nm}" for nm, t in zip(names, tps))
        return f"SELECT {first} WHERE false"
    body = ", ".join("(" + ", ".join(_duck_literal(r[nm], t) for nm, t in zip(names, tps)) + ")"
                     for r in rows)
    return f"SELECT * FROM (VALUES {body}) t({', '.join(names)})"


def _find(rows, v, vt, kt):
    for i, r in enumerate(rows):
        if _eq(v, r["k"], vt, kt):
            return i
    raise AssertionError(f"reported key not found: {v!r}")


def _from_text(v, t):
    """A reported TIMESTAMP_NS key arrives as its exact text."""
    if t == "TIMESTAMP_NS" and v is not None and not isinstance(v, int):
        con = duckdb.connect()
        out = con.execute("SELECT epoch_ns(CAST(? AS TIMESTAMP_NS))", [str(v)]).fetchone()[0]
        con.close()
        return out
    return v


def _reported(res, left, right, lkt, rkt):
    removed = {_find(left, _from_text(r["k"], lkt), lkt, lkt) for r in res.removed}
    added = {_find(right, _from_text(r["k"], rkt), rkt, rkt) for r in res.added}
    cells = {(_find(left, _from_text(c.key["k"], lkt), lkt, lkt), c.column) for c in res.changed_cells}
    return removed, added, cells


def _only_differing_buckets(monkeypatch, rng):
    """Small buckets, and never "most buckets differ, read every row": a fingerprint that
    called two unequal values equal would then hide the difference, and the oracle sees it."""
    monkeypatch.setattr(core, "_BUCKET_ROWS", rng.choice([1, 1, 2, 3, 2000]))
    if rng.random() < 0.8:
        monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)


@pytest.mark.parametrize("seed", range(SEEDS * len(KEYS)))
def test_postgres_against_parquet_follows_the_rules(pg, tmp_path, monkeypatch, seed):
    rng = random.Random(seed)
    lkt, rkt, lpool, rpool = KEYS[seed % len(KEYS)]
    # few columns per table most of the time, so a row often differs in one cell only
    cols = rng.sample(sorted(COLUMNS), rng.choice([1, 1, 2, 3, rng.randint(1, len(COLUMNS))]))
    pgt = {c: COLUMNS[c][0] for c in cols}
    dkt = {c: COLUMNS[c][1] for c in cols}
    lrule = {c: _rt_pg(pgt[c]) for c in cols}
    rrule = {c: _rt_duck(dkt[c]) for c in cols}
    left, right = _tables(rng, _rt_pg(lkt), _rt_duck(rkt), lpool, rpool, cols, lrule, rrule,
                          {c: COLUMNS[c][2] for c in cols}, {c: COLUMNS[c][3] for c in cols})
    flip = rng.random() < 0.5
    _pg_table(pg, "ora", left, cols, lkt, pgt)
    path = _parquet(tmp_path / "r.parquet", _duck_sql(right, cols, rkt, dkt))
    want = _expected(left, right, cols, _rt_pg(lkt), _rt_duck(rkt), lrule, rrule)
    _only_differing_buckets(monkeypatch, rng)
    for engine in ("bucket", "sql"):
        lk, rk = _rt_pg(lkt), _rt_duck(rkt)
        if flip:  # Parquet on the left: its "removed" rows are the PostgreSQL table's "added"
            with diff(ParquetSource(path), PostgresSource("ora"), key=["k"], engine=engine) as res:
                added = {_find(right, _from_text(r["k"], rkt), rk, rk) for r in res.removed}
                removed = {_find(left, r["k"], lk, lk) for r in res.added}
                cells = set()
                for c in res.changed_cells:
                    j = _find(right, _from_text(c.key["k"], rkt), rk, rk)
                    cells.add((_find(left, right[j]["k"], rk, lk), c.column))
                got = (removed, added, cells)
                info = res.engine
        else:
            with diff(PostgresSource("ora"), ParquetSource(path), key=["k"], engine=engine) as res:
                got = _reported(res, left, right, lk, rk)
                info = res.engine
        assert want[2] - got[2] == set(), f"{engine}: reported equal, but the values differ"
        assert got[:2] == want[:2], f"{engine}: wrong added/removed keys"
        assert got[2] - want[2] == set(), f"{engine}: reported changed, but the values are equal"
        side = "right" if flip else "left"
        assert info["database"][side]["snapshot"]["read_only"] is True
        if engine == "bucket" and not ({"dec_d", "tm"} & set(cols)):
            assert info["used"] == "bucket", info


@pytest.mark.parametrize("seed", range(SEEDS))
def test_postgres_against_postgres_follows_the_rules(pg, monkeypatch, seed):
    rng = random.Random(1000 + seed)
    lkt, _, lpool, _ = KEYS[seed % len(KEYS)]
    cols = rng.sample(sorted(PG_PAIRS), rng.choice([1, 2, rng.randint(1, len(PG_PAIRS))]))
    lt = {c: PG_PAIRS[c][0] for c in cols}
    rt = {c: PG_PAIRS[c][1] for c in cols}
    lrule = {c: _rt_pg(lt[c]) for c in cols}
    rrule = {c: _rt_pg(rt[c]) for c in cols}
    pool = {c: [v for v in COLUMNS[c][2] if not (isinstance(v, float) and v != v and c == "r_d")]
            for c in cols}
    rpool = {c: pool[c] + [v for v in COLUMNS[c][3] if isinstance(v, (int, Decimal, str, bytes, bool))
                           and not isinstance(v, float)] for c in cols}
    left, right = _tables(rng, _rt_pg(lkt), _rt_pg(lkt), lpool, lpool, cols, lrule, rrule, pool, rpool)
    _pg_table(pg, "pl", left, cols, lkt, lt)
    _pg_table(pg, "pr", right, cols, lkt, rt)
    want = _expected(left, right, cols, _rt_pg(lkt), _rt_pg(lkt), lrule, rrule)
    _only_differing_buckets(monkeypatch, rng)
    for engine in ("bucket", "sql"):
        with diff(PostgresSource("pl"), PostgresSource("pr"), key=["k"], engine=engine) as res:
            got = _reported(res, left, right, _rt_pg(lkt), _rt_pg(lkt))
            info = res.engine
        assert want[2] - got[2] == set(), f"{engine}: reported equal, but the values differ"
        assert got[:2] == want[:2], f"{engine}: wrong added/removed keys"
        assert got[2] - want[2] == set(), f"{engine}: reported changed, but the values are equal"
        assert info["database"]["shared_snapshot"] is True


@pytest.mark.parametrize("col", sorted(c for c in COLUMNS if c not in ("dec_d", "tm")))
def test_every_value_pair_alone_in_its_bucket(pg, tmp_path, monkeypatch, col):
    """Every pair of pool values, one pair per row and every row alone in its bucket, so only
    the bucket checksums decide which rows are read: two unequal values that checksummed alike
    would go unreported here."""
    from lakesift.engine.bucket import int_key_bucket

    pgt, dkt, lpool, rpool = COLUMNS[col]
    pairs = [(a, b) for a in lpool for b in rpool]
    left = [{"k": i, col: a} for i, (a, _) in enumerate(pairs)]
    right = [{"k": i, col: b} for i, (_, b) in enumerate(pairs)]
    import lakesift.engine as engine

    options = engine.EngineOptions
    monkeypatch.setattr(engine, "EngineOptions", lambda **kw: options(buckets=65521, **kw))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    _pg_table(pg, "alone", left, [col], "bigint", {col: pgt})
    path = _parquet(tmp_path / "r.parquet", _duck_sql(right, [col], "BIGINT", {col: dkt}))
    want = {i for i, (a, b) in enumerate(pairs) if not _eq(a, b, _rt_pg(pgt), _rt_duck(dkt))}
    with diff(PostgresSource("alone"), ParquetSource(path), key=["k"]) as res:
        got = {c.key["k"] for c in res.changed_cells}
        info = res.engine
    assert info["used"] == "bucket" and info["rows_compared"] == "differing buckets", info
    buckets = info["buckets"]
    assert len({int_key_bucket(i, buckets) for i in range(len(pairs))}) == len(pairs)
    assert got == want
    assert info["database"]["left"]["rows_read"] == len(want)


def test_oracle_tables_cover_every_supported_type():
    covered = {PostgresDialect().rule_type(t) for t, _, _, _ in COLUMNS.values()}
    for want in ("BIGINT", "INTEGER", "DOUBLE", "FLOAT", "BOOLEAN", "VARCHAR", "DATE", "TIMESTAMP",
                 "TIMESTAMP WITH TIME ZONE", "UUID", "BLOB", "DECIMAL(10,2)", "time without time zone"):
        assert want in covered, want


# -- reading --------------------------------------------------------------------------------------


def _big(pg, name="big", n=20_000):
    pg.execute(f"DROP TABLE IF EXISTS {name}")
    pg.execute(f"CREATE TABLE {name} AS SELECT i AS id, i * 2 AS v, md5(i::text) AS s "
               f"FROM generate_series(1, {n}) i")
    pg.execute(f"ANALYZE {name}")


def test_only_the_rows_of_differing_buckets_are_read(pg, tmp_path):
    _big(pg)
    rp = _parquet(tmp_path / "r.parquet",
                  "SELECT i AS id, CASE WHEN i IN (17, 9000) THEN -1 ELSE i * 2 END AS v, md5(CAST(i AS VARCHAR)) AS s "
                  "FROM range(1, 20001) t(i) WHERE i <> 555")
    code, out, err = _run(["postgres:public.big", rp, "-k", "id", "--json"])
    assert code == 1, err
    j = json.loads(out)
    assert j["summary"]["changed"] == 2 and j["summary"]["removed"] == 1
    e = j["engine"]
    assert e["requested"] == "bucket" and e["used"] == "bucket"
    assert e["differing_buckets"] <= 3
    assert e["database"]["left"]["rows_read"] <= 3 * 20_000 / e["buckets"] * 3
    assert "read" in err and "read-only transaction" in err


def test_identical_tables_read_no_rows(pg, tmp_path):
    _big(pg)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 20001) t(i)")
    code, out, err = _run(["postgres:big", rp, "-k", "id", "--json"])
    assert code == 0, (out, err)
    assert json.loads(out)["engine"]["database"]["left"]["rows_read"] == 0


def test_sql_engine_reads_every_row_and_agrees(pg, tmp_path):
    _big(pg, n=3000)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(CASE WHEN i = 5 THEN 0 "
                  "ELSE i * 2 END AS INTEGER) AS v, md5(CAST(i AS VARCHAR)) AS s FROM range(1, 3001) t(i)")
    outs = {}
    for engine in ("sql", "bucket"):
        code, out, _ = _run(["postgres:big", rp, "-k", "id", "--json", "--show-values", "--engine", engine])
        assert code == 1
        j = json.loads(out)
        outs[engine] = (j["summary"], j["changed_cells"])
        if engine == "sql":
            assert j["engine"]["database"]["left"]["rows_read"] == 3000
    assert outs["sql"] == outs["bucket"]


def test_scan_and_read_see_one_snapshot(pg, server, tmp_path, monkeypatch):
    """A write committed between the bucket scan and the read of the differing buckets is not
    seen: the read reports what the scan saw."""
    _big(pg, n=2000)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 2001) t(i)")
    pg.execute("UPDATE big SET v = -1 WHERE id = 7")
    real_fetch = PostgresSource.fetch
    writer = psycopg.connect(server, autocommit=True)

    def fetch(self, *a, **kw):
        writer.execute("UPDATE big SET v = 14 WHERE id = 7")  # back to the Parquet value
        writer.execute("UPDATE big SET v = -5 WHERE id = 8")  # a new difference
        return real_fetch(self, *a, **kw)

    monkeypatch.setattr(PostgresSource, "fetch", fetch)
    try:
        code, out, _ = _run(["postgres:big", rp, "-k", "id", "--json", "--show-values"])
    finally:
        writer.close()
    assert code == 1
    cells = json.loads(out)["changed_cells"]
    assert [(c["key"]["id"], c["old"]) for c in cells] == [(7, -1)], cells


def test_two_tables_on_one_server_share_a_snapshot(pg, server, monkeypatch):
    _big(pg, "ta", 500)
    _big(pg, "tb", 500)
    from lakesift.engine.sides import PostgresSide

    real = PostgresSide.export_snapshot
    writer = psycopg.connect(server, autocommit=True)

    def export(self):
        sid = real(self)
        writer.execute("UPDATE tb SET v = 0 WHERE id = 3")  # after the left snapshot: unseen
        return sid

    monkeypatch.setattr(PostgresSide, "export_snapshot", export)
    try:
        code, out, err = _run(["postgres:ta", "postgres:tb", "-k", "id", "--json"])
    finally:
        writer.close()
    assert code == 0, (out, err)
    j = json.loads(out)
    assert j["engine"]["database"]["shared_snapshot"] is True
    assert "snapshot shared by both sides" in err


def test_session_is_read_only_and_select_is_enough(pg, tmp_path, monkeypatch):
    _big(pg, n=100)
    role = "lsr_reader_" + re.sub(r"\W", "_", pg.execute("SELECT current_database()").fetchone()[0])
    if not pg.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchall():
        pg.execute(f'CREATE ROLE "{role}" LOGIN')
    pg.execute(f'GRANT USAGE ON SCHEMA public TO "{role}"')
    pg.execute(f'GRANT SELECT ON big TO "{role}"')
    monkeypatch.setenv("PGUSER", role)
    src = PostgresSource("big")
    side = src.side()
    try:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            side._conn.execute("CREATE TEMP TABLE x (a int)")  # bypassing the guard on purpose
        side.begin_pass()
        assert side._query("SHOW transaction_read_only")[0][0] == "on"
        assert side._query("SHOW transaction_isolation")[0][0] == "repeatable read"
        side.end_pass()
    finally:
        src.close()
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 101) t(i)")
    code, out, err = _run(["postgres:big", rp, "-k", "id"])
    assert code == 0, (out, err)


def test_hostile_names_are_quoted(pg, tmp_path):
    table = 'x"; DROP TABLE victim; --'
    col = "v'); DELETE FROM victim; --"
    pg.execute("DROP TABLE IF EXISTS victim")
    pg.execute("CREATE TABLE victim (a int)")
    pg.execute("INSERT INTO victim VALUES (1)")
    qt = '"' + table.replace('"', '""') + '"'
    pg.execute(f"DROP TABLE IF EXISTS {qt}")
    pg.execute(f'CREATE TABLE {qt} (id int, "{col}" text, "Mixed Case" int)')
    pg.execute(f"INSERT INTO {qt} VALUES (1, 'a', 1), (2, 'b', 2)")
    rp = _parquet(tmp_path / "r.parquet", f"SELECT 1 AS id, 'a' AS \"{col}\", 1 AS \"Mixed Case\" "
                  f"UNION ALL SELECT 2, 'c', 2")
    code, out, err = _run([f"postgres:public.{qt}", rp, "-k", "id", "--json"])
    assert code == 1, (out, err)
    j = json.loads(out)
    assert [c["column"] for c in j["changed_cells"]] == [col]
    assert pg.execute("SELECT count(*) FROM victim").fetchone()[0] == 1


def test_schema_only_reads_the_catalog(pg, tmp_path):
    _big(pg, n=10)
    rp = _parquet(tmp_path / "r.parquet", "SELECT 1 AS id, 2 AS v")
    code, out, err = _run(["postgres:big", rp, "--schema-only", "--json"])
    assert code == 1, err
    j = json.loads(out)
    # id and v are integer on both sides (no change); s is only in PostgreSQL
    assert [(c["column"], c["kind"]) for c in j["schema_changes"]] == [("s", "removed")], j
    assert j["engine"]["requested"] == "sql" if "engine" in j else True


# -- what cannot be trusted is never exit 0 ------------------------------------------------------


def _pair(pg, tmp_path, ddl, rows, parquet_sql):
    pg.execute("DROP TABLE IF EXISTS t")
    pg.execute(f"CREATE TABLE t ({ddl})")
    for r in rows:
        pg.execute(f"INSERT INTO t VALUES ({r})")
    pg.execute("ANALYZE t")
    return _parquet(tmp_path / "r.parquet", parquet_sql)


@pytest.mark.parametrize("ddl, rows, parquet_sql, needle", [
    ("id int, doc jsonb", ["1, '{}'"], "SELECT 1 AS id, '{}' AS doc", "'doc'"),
    ("id int, amount numeric", ["1, 1.5"], "SELECT 1 AS id, 1.5 AS amount", "'amount'"),
    ("id int, n numeric(10,2)", ["1, 'NaN'"], "SELECT 1 AS id, CAST(1 AS DECIMAL(10,2)) AS n", "NaN"),
    ("id int, t timestamp", ["1, 'infinity'"], "SELECT 1 AS id, TIMESTAMP '2024-01-01' AS t", "PostgreSQL"),
    ("id int, v int", ["NULL, 1", "1, 1"], "SELECT 1 AS id, 1 AS v", "NULL"),
    ("id int, v int", ["1, 1", "1, 1"] + [f"{i}, {i}" for i in range(2, 200)],
     "SELECT CAST(i AS INTEGER) AS id, CAST(i AS INTEGER) AS v FROM range(1, 200) t(i)", "duplicate"),
    ("id int, i interval", ["1, '1 day'"], "SELECT 1 AS id, INTERVAL 1 DAY AS i", "'i'"),
])
def test_untrustworthy_is_exit_2(pg, tmp_path, ddl, rows, parquet_sql, needle):
    rp = _pair(pg, tmp_path, ddl, rows, parquet_sql)
    for engine in ("bucket", "sql"):
        code, out, err = _run(["postgres:t", rp, "-k", "id", "--engine", engine])
        assert code == 2, (engine, out, err)
        assert "error" in err and needle in err, err


def test_refused_column_can_be_excluded(pg, tmp_path):
    rp = _pair(pg, tmp_path, "id int, doc jsonb, v int", ["1, '{}', 5"],
               "SELECT 1 AS id, '{}' AS doc, 5 AS v")
    code, out, err = _run(["postgres:t", rp, "-k", "id", "--exclude", "doc", "--json"])
    j = json.loads(out)
    # The values match; the column's type still differs (jsonb against VARCHAR), which is
    # reported as a schema change, as for any excluded column.
    assert code == 1, err
    assert j["summary"]["changed"] == 0 and j["summary"]["schema_changes"] == 1
    assert j["schema_changes"][0]["column"] == "doc"


def test_dates_before_the_common_era_are_compared(pg, tmp_path):
    pg.execute("DROP TABLE IF EXISTS t")
    pg.execute("CREATE TABLE t (id int, d date, ts timestamp)")
    pg.execute("INSERT INTO t VALUES (1, '0044-03-15 BC', '0044-03-15 12:00:00.000001 BC'), "
               "(2, '4713-01-01 BC', '0001-01-01 00:00:00 BC')")
    days, us = zip(*pg.execute("SELECT d - DATE '1970-01-01', "
                               "CAST(EXTRACT(EPOCH FROM ts) * 1000000 AS bigint) FROM t ORDER BY id").fetchall())
    rp = _parquet(tmp_path / "r.parquet",
                  f"SELECT 1 AS id, DATE '1970-01-01' + {days[0]} AS d, make_timestamp(CAST({us[0]} AS BIGINT)) AS ts "
                  f"UNION ALL SELECT 2, DATE '1970-01-01' + {days[1] + 1}, make_timestamp(CAST({us[1]} AS BIGINT))")
    for engine in ("bucket", "sql"):
        code, out, err = _run(["postgres:t", rp, "-k", "id", "--json", "--engine", engine])
        j = json.loads(out)
        assert code == 1, err
        assert [(c["key"]["id"], c["column"]) for c in j["changed_cells"]] == [(2, "d")]


def test_unfingerprintable_but_exact_type_reads_every_row_and_says_why(pg, tmp_path):
    rp = _pair(pg, tmp_path, "id int, t time", ["1, '10:00:00'", "2, '11:00:00.000001'"],
               "SELECT 1 AS id, TIME '10:00:00' AS t UNION ALL SELECT 2, TIME '11:00:00'")
    code, out, err = _run(["postgres:t", rp, "-k", "id", "--json"])
    assert code == 1
    j = json.loads(out)
    assert j["engine"]["used"] == "sql" and "cannot compare" in j["engine"]["reason"]
    assert j["engine"]["database"]["left"]["rows_read"] == 2
    assert [c["key"]["id"] for c in j["changed_cells"]] == [2]
    assert "engine: sql" in err


def test_missing_table_and_bad_connection_are_errors(pg, tmp_path, monkeypatch):
    rp = _parquet(tmp_path / "r.parquet", "SELECT 1 AS id")
    code, _, err = _run(["postgres:no_such_table", rp, "-k", "id"])
    assert code == 2 and "not found" in err
    monkeypatch.setenv("PGDATABASE", "no_such_database")
    monkeypatch.setenv("PGPASSWORD", "pw-SENTINEL-1")
    code, out, err = _run(["postgres:t", rp, "-k", "id", "--json"])
    assert code == 2 and "cannot connect" in err
    assert "pw-SENTINEL-1" not in out + err


def test_char_padding_follows_postgresql(pg, tmp_path):
    rp = _pair(pg, tmp_path, "id int, c character(4)", ["1, 'ab'", "2, 'ab  '"],
               "SELECT 1 AS id, 'ab' AS c UNION ALL SELECT 2, 'ab  '")
    code, out, _ = _run(["postgres:t", rp, "-k", "id", "--json"])
    j = json.loads(out)
    # PostgreSQL stores 'ab' and 'ab  ' alike in character(4); the Parquet 'ab  ' differs
    assert code == 1 and [c["key"]["id"] for c in j["changed_cells"]] == [2]


# -- rows the role cannot see, and tables changed under the snapshot ----------------------------


def _role(pg, name, extra=""):
    """A login role unique to this database (roles are shared by the whole server)."""
    db = re.sub(r"\W", "_", pg.execute("SELECT current_database()").fetchone()[0])
    role = f"lsr_{name}_{db}"
    if not pg.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchall():
        pg.execute(f'CREATE ROLE "{role}" LOGIN {extra}')
    pg.execute(f'GRANT USAGE ON SCHEMA public TO "{role}"')
    return role


def _rls_table(pg, tmp_path):
    """rls_t: 100 rows; a policy shows a reader only the even ids. The Parquet side has all."""
    pg.execute("DROP VIEW IF EXISTS rls_v_reader, rls_v_owner")
    pg.execute("DROP TABLE IF EXISTS rls_t")
    pg.execute("CREATE TABLE rls_t (id int, v int)")
    pg.execute("INSERT INTO rls_t SELECT i, i * 2 FROM generate_series(1, 100) i")
    pg.execute("ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY")
    pg.execute("CREATE POLICY even_only ON rls_t FOR SELECT USING (id % 2 = 0)")
    pg.execute("ANALYZE rls_t")
    return _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) "
                    "AS v FROM range(1, 101) t(i)")


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_rows_hidden_by_row_level_security_are_an_error(pg, tmp_path, monkeypatch, engine):
    rp = _rls_table(pg, tmp_path)
    reader = _role(pg, "rls_reader")
    pg.execute(f'GRANT SELECT ON rls_t TO "{reader}"')
    # a view owned by the reader: the policy applies to the view owner, so it filters too
    pg.execute("CREATE VIEW rls_v_reader AS SELECT * FROM rls_t")
    pg.execute(f'ALTER VIEW rls_v_reader OWNER TO "{reader}"')
    # a view owned by the table owner, who is not subject to the policy: every row
    pg.execute("CREATE VIEW rls_v_owner AS SELECT * FROM rls_t")
    pg.execute(f'GRANT SELECT ON rls_v_owner TO "{reader}"')
    monkeypatch.setenv("PGUSER", reader)
    for table in ("rls_t", "rls_v_reader"):
        code, out, err = _run([f"postgres:{table}", rp, "-k", "id", "--engine", engine])
        assert code == 2, (table, out, err)
        assert "row-level security would hide rows" in err and "BYPASSRLS" in err, err
    code, out, err = _run(["postgres:rls_v_owner", rp, "-k", "id", "--engine", engine])
    assert code == 0, (out, err)


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_a_role_that_bypasses_row_level_security_compares_every_row(pg, tmp_path, monkeypatch, engine):
    rp = _rls_table(pg, tmp_path)
    bypass = _role(pg, "rls_bypass", "BYPASSRLS")
    pg.execute(f'GRANT SELECT ON rls_t TO "{bypass}"')
    monkeypatch.setenv("PGUSER", bypass)
    code, out, err = _run(["postgres:rls_t", rp, "-k", "id", "--engine", engine, "--json"])
    assert code == 0, (out, err)
    pg.execute("UPDATE rls_t SET v = 0 WHERE id = 3")  # an odd id: the policy would hide it
    code, out, err = _run(["postgres:rls_t", rp, "-k", "id", "--engine", engine, "--json"])
    assert code == 1, (out, err)
    assert [c["key"]["id"] for c in json.loads(out)["changed_cells"]] == [3]


def test_the_table_owner_compares_every_row(pg, tmp_path):
    rp = _rls_table(pg, tmp_path)  # the test connection's role owns rls_t
    pg.execute("DELETE FROM rls_t WHERE id = 5")
    code, out, err = _run(["postgres:rls_t", rp, "-k", "id", "--json"])
    assert code == 1, (out, err)
    assert json.loads(out)["summary"]["added"] == 1


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_columns_changed_before_the_snapshot_are_an_error(pg, server, tmp_path, monkeypatch, engine):
    """The columns are planned from the catalog before the pass; a column added or retyped
    in between is caught inside the pass."""
    from lakesift.engine.sides import PostgresSide

    _big(pg, n=200)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 201) t(i)")
    real = PostgresSide.begin_pass
    writer = psycopg.connect(server, autocommit=True)

    def begin(self, *a, **kw):
        writer.execute("ALTER TABLE big ALTER COLUMN v TYPE bigint")
        return real(self, *a, **kw)

    monkeypatch.setattr(PostgresSide, "begin_pass", begin)
    try:
        code, out, err = _run(["postgres:big", rp, "-k", "id", "--engine", engine])
    finally:
        writer.close()
    # the message is wrapped at the terminal width
    assert code == 2 and "changed while lake-sift was reading" in " ".join(err.split()), (out, err)


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_truncate_and_rewrite_wait_for_the_comparison(pg, server, tmp_path, monkeypatch, engine):
    """TRUNCATE and a rewriting ALTER TABLE are not MVCC-safe: committed after the snapshot,
    the table would look empty. The pass locks the table before its snapshot, so they wait."""
    _big(pg, n=300)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 301) t(i)")
    pg.execute("UPDATE big SET v = -1 WHERE id = 9")  # so the bucket engine reads a bucket
    real = PostgresSource.fetch
    writer = psycopg.connect(server, autocommit=True)
    writer.execute("SET lock_timeout = '300ms'")
    blocked = []

    def fetch(self, *a, **kw):
        for ddl in ("TRUNCATE big", "ALTER TABLE big ALTER COLUMN s TYPE varchar(40)"):
            try:
                writer.execute(ddl)
            except psycopg.errors.LockNotAvailable:
                blocked.append(ddl)
        return real(self, *a, **kw)

    monkeypatch.setattr(PostgresSource, "fetch", fetch)
    try:
        code, out, err = _run(["postgres:big", rp, "-k", "id", "--json", "--engine", engine])
    finally:
        writer.close()
    assert blocked == ["TRUNCATE big", "ALTER TABLE big ALTER COLUMN s TYPE varchar(40)"]
    assert code == 1, (out, err)
    j = json.loads(out)
    assert j["summary"]["changed"] == 1 and j["summary"]["removed"] == 0


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_a_relation_that_cannot_be_locked_is_refused(pg, tmp_path, engine):
    """PostgreSQL has no LOCK TABLE for a materialized view, so a REFRESH could replace its rows
    under the snapshot: an error, not a comparison."""
    pg.execute("DROP MATERIALIZED VIEW IF EXISTS mv")
    pg.execute("CREATE MATERIALIZED VIEW mv AS SELECT i AS id FROM generate_series(1, 10) i")
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id FROM range(1, 11) t(i)")
    code, out, err = _run(["postgres:mv", rp, "-k", "id", "--engine", engine])
    assert code == 2 and "cannot lock" in " ".join(err.split()), (out, err)


# -- inputs that change during the comparison -----------------------------------------------------


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_a_database_input_counts_as_checked(pg, tmp_path, engine):
    """Its rows come from one snapshot, so it is not reported as "unchecked"."""
    _big(pg, n=200)
    rp = _parquet(tmp_path / "r.parquet", "SELECT CAST(i AS INTEGER) AS id, CAST(i * 2 AS INTEGER) AS v, "
                  "md5(CAST(i AS VARCHAR)) AS s FROM range(1, 201) t(i)")
    code, out, err = _run(["postgres:big", rp, "-k", "id", "--json", "--engine", engine])
    assert code == 0, (out, err)
    inputs = json.loads(out)["inputs"]
    assert inputs["status"] == "unchanged" and inputs["left"]["kind"] == "postgres"
    assert "not checked" not in err


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_a_file_rewritten_while_the_database_is_read_is_exit_2(pg, tmp_path, monkeypatch, engine):
    _big(pg, n=2000)
    sql = ("SELECT CAST(i AS INTEGER) AS id, CAST(CASE WHEN i = 7 THEN 0 ELSE i * 2 END AS INTEGER) "
           "AS v, md5(CAST(i AS VARCHAR)) AS s FROM range(1, {}) t(i)")
    rp = _parquet(tmp_path / "r.parquet", sql.format(2001))
    real_fetch = PostgresSource.fetch

    def fetch(self, *a, **kw):
        _parquet(tmp_path / "r.parquet", sql.format(1501))
        return real_fetch(self, *a, **kw)

    monkeypatch.setattr(PostgresSource, "fetch", fetch)
    code, out, err = _run(["postgres:big", rp, "-k", "id", "--json", "--engine", engine])
    assert code == 2, (out, err)
    inputs = json.loads(out)["inputs"]
    assert inputs["status"] == "changed"
    assert inputs["left"]["unchanged"] is True and inputs["right"]["unchanged"] is False


def test_postgres_against_a_streamed_delta_table(pg, tmp_path):
    """The bucket scan and the read of its differing buckets use the one Delta version loaded."""
    deltalake = pytest.importorskip("deltalake")
    _big(pg, n=2000)
    rows = duckdb.sql("SELECT CAST(i AS INTEGER) AS id, CAST(CASE WHEN i = 7 THEN 0 ELSE i * 2 END "
                      "AS INTEGER) AS v, md5(CAST(i AS VARCHAR)) AS s FROM range(1, 2001) t(i)")
    path = str(tmp_path / "t")
    table = rows.to_arrow_table()
    deltalake.write_deltalake(path, table)
    deltalake.write_deltalake(path, table.slice(0, 5), mode="overwrite")
    code, out, err = _run(["postgres:big", f"delta:{path}@0", "-k", "id", "--json", "--show-values"])
    assert code == 1, (out, err)
    j = json.loads(out)
    assert [(c["key"]["id"], c["old"], c["new"]) for c in j["changed_cells"]] == [(7, 14, 0)]
    assert j["summary"]["added"] == j["summary"]["removed"] == 0
    assert j["inputs"]["status"] == "unchanged"


def test_a_changed_row_with_a_nan_key_is_found(pg, tmp_path):
    """pyarrow leaves NaN out of the file's statistics, by which DuckDB 2.0 skips row groups."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    pg.execute("DROP TABLE IF EXISTS nan_key")
    pg.execute("CREATE TABLE nan_key (k double precision, v bigint)")
    pg.execute("INSERT INTO nan_key SELECT i, 1 FROM generate_series(0, 19999) i")
    pg.execute("INSERT INTO nan_key VALUES ('NaN', 2), (-5, 1)")
    pq.write_table(pa.table({"k": [NAN, -5.0], "v": [1, 1]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"k": [float(i) for i in range(20000)], "v": [1] * 20000}), tmp_path / "b.parquet")
    for engine in ("bucket", "sql"):
        code, out, err = _run([str(tmp_path / "*.parquet"), "postgres:public.nan_key", "-k", "k",
                               "--engine", engine, "--json"])
        assert code == 1, err
        s = json.loads(out)["summary"]
        assert (s["changed"], s["added"], s["removed"]) == (1, 0, 0)
