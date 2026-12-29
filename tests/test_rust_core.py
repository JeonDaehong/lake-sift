"""The Rust core computes the same bucket scan as DuckDB's SQL, number by number.

The SQL is the reference: it is what the database on the other side computes too, and
tests/test_engine_normalize.py checks it against the plain Python statement of the rules. These
tests need the compiled module; without it they are skipped, or fail when LAKESIFT_TEST_RUST is
set (as it is where CI builds the module). LAKESIFT_RUST_SEEDS raises the number of random tables.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import random
import subprocess
import sys

import duckdb
import pytest
from typer.testing import CliRunner

from engine_support import pg_env, start_postgres
from lakesift.cli import app
from lakesift.engine import DIFFERENT, SAME, DuckDBSide, EngineOptions, compare, scan_buckets
from lakesift.engine import bucket, rustcore
from lakesift.engine import normalize as n
from test_bucket_hash_collisions import POOLS
from test_typed_hash import DECIMALS, FLOATS, INTS, PAIRS, TIMES, _literal, _values

SEEDS = int(os.environ.get("LAKESIFT_RUST_SEEDS", "3"))
MODULE, WHY = rustcore.load()
if MODULE is None and os.environ.get("LAKESIFT_TEST_RUST"):
    raise RuntimeError(f"the Rust core is required here but is {WHY}")
needs_rust = pytest.mark.skipif(MODULE is None, reason=f"no Rust core: {WHY}")


def _connect():
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET threads = 2")
    return con


def _table(con, name: str, columns: dict[str, tuple[str, list[str]]]) -> None:
    """``columns``: name -> (type, SQL literals), all of the same length."""
    con.execute(f"CREATE OR REPLACE TABLE {name} ({', '.join(f'{c} {t}' for c, (t, _) in columns.items())})")
    rows = list(zip(*(v for _, v in columns.values())))
    for at in range(0, len(rows), 500):
        con.execute(f"INSERT INTO {name} VALUES " + ", ".join(f"({', '.join(r)})" for r in rows[at:at + 500]))


def _both_ways(con, lt: dict[str, str], rt: dict[str, str], key: list[str], *, buckets=7, digest=False):
    """The scan of table l, planned against a table of types ``rt``, by Rust and by SQL."""
    def plan(c, k):
        return n.plan_column(c, n.family_of(lt[c]), n.family_of(rt[c]), lt[c], rt[c], key=k)

    keys = [plan(c, True) for c in key]
    cols = [plan(c, False) for c in lt if c not in key]
    side = DuckDBSide(con, "l")
    sql = bucket._SideSQL(side, key, keys, cols, left=True, strategy="portable", digest=digest)
    side.begin_pass()
    try:
        rust = rustcore.scan(MODULE, sql, buckets, True, 0)
        rows = side.run(sql.scan_sql(buckets, True), scan=True)
    finally:
        side.end_pass()
    assert isinstance(rust, rustcore.Scan), rust
    want = {int(b): (int(c), int(h), 0, int(nk)) for b, c, h, _, _, nk in rows}
    dups = sum(int(r[1]) - int(r[4]) for r in rows)
    return (rust.buckets, rust.duplicates), (want, dups)


def _same_scan(con, lt, rt, key, **kw):
    rust, sql = _both_ways(con, lt, rt, key, **kw)
    assert rust == sql


OWN = [*INTS, *DECIMALS, *FLOATS, *TIMES, *POOLS]


@needs_rust
@pytest.mark.parametrize("digest", [False, True], ids=["text", "digest"])
@pytest.mark.parametrize("typ", dict.fromkeys(OWN))
def test_every_type_as_value_and_key(typ, digest):
    con = _connect()
    if typ in POOLS:
        vals = [f"CAST({v} AS {typ})" for v in POOLS[typ]]
    else:
        vals = []
    if typ in (*INTS, *DECIMALS, *TIMES):
        vals += [_literal(v, typ) for v in _values(typ, typ if typ in TIMES else "DOUBLE", "own")[0]]
    elif typ in FLOATS:
        vals += [_literal(v, typ) for v in _values("DECIMAL(18,4)", typ, "own")[1]]
    if typ in TIMES:
        vals += [f"CAST('{s}infinity' AS {typ})" for s in ("", "-")]
    if typ == "VARCHAR":
        vals += ["''''", "''''''", "'a'',''b'", "'\u00e4 \U0001f600'"]
    vals += [f"CAST(NULL AS {typ})"] * 2
    # one row per bucket, so that a wrong value cannot hide
    _table(con, "l", {"id": ("BIGINT", [str(i) for i in range(len(vals))]), "v": (typ, vals)})
    t = {"id": "BIGINT", "v": typ}
    _same_scan(con, t, t, ["id"], buckets=65536, digest=digest)
    _same_scan(con, t, t, ["v"], buckets=13, digest=digest)
    _same_scan(con, t, t, ["v", "id"], buckets=65536, digest=digest)


CROSS = [p for p in PAIRS if (p[1] in FLOATS) != (p[0] in FLOATS) or p[0] in TIMES]


@needs_rust
@pytest.mark.parametrize("lt,rt", CROSS, ids=[f"{a}-{b}".replace(" ", "_") for a, b in CROSS])
def test_every_pair_of_types(lt, rt):
    con = _connect()
    for seed in range(SEEDS):
        for a, b, vals in ((lt, rt, 0), (rt, lt, 1)):
            vals = [_literal(v, a) for v in _values(lt, rt, seed)[vals]]
            if a in TIMES:
                vals += [f"CAST('{s}infinity' AS {a})" for s in ("", "-")]
            _table(con, "l", {"id": ("INTEGER", [str(i) for i in range(len(vals))]), "v": (a, vals)})
            _same_scan(con, {"id": "INTEGER", "v": a}, {"id": "BIGINT", "v": b}, ["id"], buckets=65536)


@needs_rust
@pytest.mark.parametrize("seed", range(SEEDS * 5))
def test_random_tables(seed):
    """Several columns of any types, one or two key columns with repeats and NULLs."""
    rng = random.Random(seed)
    con = _connect()
    types = rng.sample(list(POOLS), 6)
    rows = rng.choice([1, 50, 3000])
    cols = {f"c{i}": (t, [f"CAST({v} AS {t})" for v in rng.choices([*POOLS[t], "NULL"], k=rows)])
            for i, t in enumerate(types)}
    cols["k"] = ("BIGINT", [rng.choice(["NULL", str(rng.randint(-9, 9)), str(rng.getrandbits(62))])
                            for _ in range(rows)])
    _table(con, "l", cols)
    t = {c: typ for c, (typ, _) in cols.items()}
    key = rng.choice([["k"], ["c0"], ["c1", "k"], ["k", "c2", "c3"]])
    _same_scan(con, t, t, key, buckets=rng.choice([1, 7, 1000]), digest=rng.random() < 0.3)


@needs_rust
def test_many_batches_and_threads():
    """More rows than one batch, and a budget smaller than one batch."""
    con = _connect()
    con.execute("CREATE TABLE l AS SELECT i AS id, i % 1000 / 7 AS v, repeat('x', (i % 50)::INTEGER) AS s "
                "FROM range(200000) t(i) UNION ALL SELECT 5, 1.0, 'again'")
    t = {"id": "BIGINT", "v": "DOUBLE", "s": "VARCHAR"}
    for threads, budget in ((1, 2**28), (4, 2**28), (4, 1)):
        con.execute(f"SET threads = {threads}")
        old, rustcore._MAX_BUDGET = rustcore._MAX_BUDGET, budget
        try:
            rust, sql = _both_ways(con, t, t, ["id"], buckets=100)
        finally:
            rustcore._MAX_BUDGET = old
        assert rust == sql and rust[1] == 1


# -- the row hash has no structure a sum could hide (see tests/test_bucket_hash_collisions.py) ----

@needs_rust
@pytest.mark.parametrize("typ", POOLS)
def test_values_that_trade_places_change_the_sum(typ):
    con = _connect()
    a, b, *_ = [f"CAST({v} AS {typ})" for v in POOLS[typ]]
    opt = EngineOptions(buckets=1, recheck=False, fingerprint="portable")

    def verdict(right):
        for name, rows in (("l", [(1, a, b), (2, b, a), (3, "NULL", a)]), ("r", right)):
            con.execute(f"CREATE OR REPLACE TABLE {name} (id BIGINT, v {typ}, w {typ})")
            con.execute(f"INSERT INTO {name} VALUES " + ", ".join(f"({i}, {x}, {y})" for i, x, y in rows))
        scan = scan_buckets(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opt)
        assert scan.fingerprint_by == {"left": "rust", "right": "rust"}
        return compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opt).verdict

    assert verdict([(3, "NULL", a), (1, a, b), (2, b, a)]) == SAME
    assert verdict([(1, b, a), (2, a, b), (3, "NULL", a)]) == DIFFERENT  # rows swapped
    assert verdict([(1, a, b), (2, b, a), (3, a, "NULL")]) == DIFFERENT  # a NULL moved
    assert verdict([(1, a, a), (2, b, b), (3, "NULL", a)]) == DIFFERENT  # one column swapped


# -- failures: never a result ---------------------------------------------------------------------

@needs_rust
def test_an_error_while_reading_is_raised():
    con = _connect()
    # so that the bad row is read long after the first batches: more than DuckDB's buffer holds
    con.execute("SET threads = 1")
    con.execute("CREATE TABLE t AS SELECT i AS id, CASE WHEN i = 5900000 THEN 'x' ELSE '1' END AS s "
                "FROM range(6000000) t(i)")
    con.execute("CREATE VIEW l AS SELECT id, CAST(s AS INTEGER) AS v FROM t")
    con.execute("CREATE TABLE r AS SELECT i AS id, 1 AS v FROM range(6000000) t(i)")
    with pytest.raises(rustcore.RustCoreError, match="failed while reading"):
        scan_buckets(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                     options=EngineOptions(fingerprint="portable"))


@needs_rust
def test_types_and_forms_that_do_not_go_together_are_refused():
    import pyarrow as pa

    def scan(col, form, keys=1, int_key=False, buckets=3):
        t = pa.table({"a": col})
        return MODULE.scan_md5(t.to_reader(), [form], keys=keys, int_key=int_key, buckets=buckets,
                               digest=False, distinct=True, threads=2, budget=1000)

    ints = pa.array([1, 2, 2])
    assert scan(ints, "exact")[1] == 1
    for col, form, kw in [(ints, "text", {}), (ints, "no such form", {}), (ints, "exact", {"keys": 0}),
                          (ints, "exact", {"keys": 2}), (pa.array(["a"]), "text", {"int_key": True}),
                          (pa.array([1.5]), "exact", {}), (pa.array([1.5], pa.float32()), "float", {}),
                          (pa.array([[1]]), "raw", {})]:
        with pytest.raises(MODULE.Unsupported):
            scan(col, form, **kw)
    with pytest.raises(ValueError):
        scan(ints, "exact", buckets=0)


# -- when it is used, and how that is reported ----------------------------------------------------

def _hidden(monkeypatch, why):
    if why == "missing":
        monkeypatch.setitem(sys.modules, "lakesift._rust", None)
        import lakesift

        monkeypatch.delattr(lakesift, "_rust", raising=False)
    elif why == "turned off":
        monkeypatch.setenv("LAKESIFT_RUST", "0")
    else:
        monkeypatch.setattr(rustcore, "REVISION", -1)


@pytest.fixture(scope="module")
def pg():
    psycopg = pytest.importorskip("psycopg")
    srv, uri = start_postgres()
    with psycopg.connect(uri, autocommit=True) as c:
        c.execute("DROP TABLE IF EXISTS rust_core")
        c.execute("CREATE TABLE rust_core AS SELECT i::bigint AS id, (i / 8.0)::float8 AS v, 'it''s ' || i AS s, "
                  "(i / 100.0)::numeric(12,2) AS m, date '2020-01-01' + i AS d "
                  "FROM generate_series(1, 5000) i")
    yield uri
    if srv is not None:
        srv.cleanup()


@pytest.fixture()
def file(tmp_path):
    path = tmp_path / "f.parquet"
    duckdb.sql("SELECT i::BIGINT AS id, i / 8.0::DOUBLE AS v, 'it''s ' || i AS s, "
               "(i / 100.0::DECIMAL(12,2))::DECIMAL(12,2) AS m, DATE '2020-01-01' + i::INTEGER AS d "
               "FROM range(1, 5001) t(i)").write_parquet(str(path))
    return path


def _cli(monkeypatch, uri, *args):
    for k, v in pg_env(uri).items():
        monkeypatch.setenv(k, v)
    r = CliRunner().invoke(app, [*map(str, args), "--key", "id", "--json"])
    return r


@needs_rust
def test_a_file_against_postgres_uses_it_by_default(monkeypatch, pg, file):
    out = _cli(monkeypatch, pg, file, "postgres:rust_core")
    info = json.loads(out.stdout)["engine"]
    assert info["fingerprint_by"] == {"left": "rust", "right": "postgres"}
    assert info["differing_buckets"] == 0 and "rust_core" not in info
    assert "left by rust" in out.stderr
    out = _cli(monkeypatch, pg, "postgres:rust_core", file)
    assert json.loads(out.stdout)["engine"]["fingerprint_by"] == {"left": "postgres", "right": "rust"}


@pytest.mark.parametrize("why", ["missing", "turned off", "other version"])
def test_without_it_duckdb_gives_the_same_answer_and_says_so(monkeypatch, pg, file, why):
    first = _cli(monkeypatch, pg, file, "postgres:rust_core")
    _hidden(monkeypatch, why)
    out = _cli(monkeypatch, pg, file, "postgres:rust_core")
    a, b = json.loads(first.stdout), json.loads(out.stdout)
    info = b["engine"]
    assert info["fingerprint_by"] == {"left": "duckdb", "right": "postgres"}
    assert info["rust_core"].startswith("not used: ")
    assert "Rust core not used" in out.stderr.replace("\n", " ")
    for j in (a, b):
        for k in ("fingerprint_by", "rust_core", "database"):
            j["engine"].pop(k, None)
    assert a == b and first.exit_code == out.exit_code


@needs_rust
def test_a_failure_ends_with_exit_2(monkeypatch, pg, file):
    """What a panic inside the module becomes, too (rust/src/scan.rs tests that part)."""
    def scan_md5(*a, **k):
        raise RuntimeError("internal error: it broke")

    fake = type("M", (), {"scan_md5": staticmethod(scan_md5), "Unsupported": MODULE.Unsupported})
    monkeypatch.setattr(rustcore, "load", lambda: (fake, None))
    out = _cli(monkeypatch, pg, file, "postgres:rust_core")
    assert out.exit_code == 2, out.output
    assert "Rust core failed" in out.stderr.replace("\n", " ")
