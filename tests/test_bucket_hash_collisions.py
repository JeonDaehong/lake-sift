"""The row hash of the bucket scan when both sides have the same column types.

A bucket is taken as equal when the sums of its row hashes are equal, so (1) different rows need
different hashes and (2) the hash of a row must not be a sum or XOR of per-column parts, or rows
that trade values keep the sum. DuckDB's hash() breaks both when used as is: it hashes a 128-bit
value as hash(low half) XOR hash(high half), and hash(a, b) is mix(hash(a)) XOR hash(b).
"""

from __future__ import annotations

import json
import random

import duckdb
import pytest
from typer.testing import CliRunner

from lakesift.cli import app
from lakesift.engine import (DIFFERENT, SAME, DuckDBSide, EngineOptions, PostgresSide, compare,
                             scan_buckets)
from lakesift.engine.dialects import DuckDBDialect, PostgresDialect

from engine_support import start_postgres

NATIVE = EngineOptions(buckets=1, recheck=False, fingerprint="native")
ONE = 2**64 + 1  # both 64-bit halves are 1


def _uuid(hi: int, lo: int) -> str:
    h = f"{hi:016x}{lo:016x}"
    return f"'{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}'"


# Per type: SQL literals of different values, with those whose 128-bit storage has equal halves.
_WIDE = [0, 1, -1, 2, ONE, 2 * ONE, -ONE, 2**64, 2**63, -(2**63), 2**64 - 1]
POOLS = {
    "HUGEINT": [f"'{v}'" for v in _WIDE + [2**127 - 1]],
    "UHUGEINT": [f"'{v}'" for v in _WIDE + [2**128 - 1] if v >= 0],
    "DECIMAL(38,0)": [f"'{v}'" for v in _WIDE],
    "DECIMAL(38,2)": ["'0.00'", "'-0.01'", "'0.01'", "'1.00'", "'-1.00'", "'184467440737095516.17'"],
    "DECIMAL(19,0)": ["'0'", "'-1'", "'1'", "'2'", f"'{10**19 - 1}'", f"'{1 - 10**19}'"],
    "DECIMAL(18,2)": ["'0.00'", "'-0.01'", "'0.01'", "'1.00'", "'-1.00'", "'9999999999999999.99'"],
    # DuckDB stores a UUID with its top bit flipped, so the first four have equal halves
    "UUID": [_uuid(i ^ (1 << 63), i) for i in range(4)] + [_uuid(1, 2), _uuid(2, 1), _uuid(0, 0)],
    "BIGINT": ["'0'", "'-1'", "'1'", "'2'", f"'{2**63 - 1}'", f"'{-(2**63)}'"],
    "UBIGINT": ["'0'", "'1'", "'2'", f"'{2**63}'", f"'{2**64 - 1}'"],
    "INTEGER": ["'0'", "'-1'", "'1'", "'2'", f"'{2**31 - 1}'", f"'{-(2**31)}'"],
    "BOOLEAN": ["TRUE", "FALSE"],
    "DOUBLE": ["'0.0'", "'1.0'", "'-1.0'", "'5e-324'", "'nan'", "'inf'", "'-inf'", "'0.1'",
               "'0.30000000000000004'"],
    "FLOAT": ["'0.0'", "'1.0'", "'-1.0'", "'1e-45'", "'nan'", "'inf'", "'-inf'", "'0.1'"],
    "VARCHAR": ["''", "'a'", "'b'", "'ab'", "'a' || chr(0)", "'NULL'", "'N'", "'0'", "'123456789012'",
                "'1234567890123'", "'1234567890124'", "'é'", "'e' || chr(769)"],
    "BLOB": ["''::BLOB", "'\\x00'::BLOB", "'\\x00\\x00'::BLOB", "'a'::BLOB", "'b'::BLOB"],
    "DATE": ["'1970-01-01'", "'1969-12-31'", "'1970-01-02'", "'0001-01-01'"],
    "TIMESTAMP": ["'1970-01-01'", "'1969-12-31 23:59:59.999999'", "'1970-01-01 00:00:00.000001'"],
    "TIMESTAMP_NS": ["'1970-01-01'", "'1970-01-01 00:00:00.000001'"],
    "TIMESTAMP WITH TIME ZONE": ["'1970-01-01 00:00:00+00'", "'1969-12-31 23:59:59+00'"],
    "ENUM('x', 'y', 'z')": ["'x'", "'y'", "'z'"],
}


def _con():
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    return con


def _pair(con, ddl: str, left: list[str], right: list[str]):
    for name, rows in (("l", left), ("r", right)):
        con.execute(f"CREATE OR REPLACE TABLE {name} ({ddl})")
        con.execute(f"INSERT INTO {name} VALUES {', '.join(rows)}")
    return DuckDBSide(con, "l"), DuckDBSide(con, "r")


@pytest.mark.parametrize("typ", POOLS)
def test_every_two_values_differ(typ):
    """Each two different values of a type, in one row on each side, and against NULL."""
    pool = POOLS[typ] + ["NULL"]
    con = _con()
    rows = [(a, b) for i, a in enumerate(pool) for b in pool[i + 1:]]
    # one bucket per row: a hidden difference cannot lean on another one
    l, r = _pair(con, f"id BIGINT, v {typ}", [f"({i}, {a})" for i, (a, _) in enumerate(rows)],
                 [f"({i}, {b})" for i, (_, b) in enumerate(rows)])
    scan = scan_buckets(l, r, ["id"], options=EngineOptions(buckets=100003, fingerprint="native"))
    missed = len(rows) - len(scan.differing)
    assert scan.nonempty == len(rows) and missed == 0


@pytest.mark.parametrize("typ", POOLS)
def test_random_tables_equal_the_typed_comparison(typ):
    rng = random.Random(typ)
    pool = POOLS[typ] + ["NULL"]
    con = _con()
    for _ in range(12):
        def row(i):
            return [str(i), rng.choice(pool), rng.choice(pool)]
        left = [row(i) for i in range(6)]
        right = [list(x) for x in left]
        kind = rng.choice(["none", "cell", "swap rows", "swap columns"])
        a, b = rng.sample(range(6), 2)
        if kind == "cell":
            right[a][1] = rng.choice(pool)
        elif kind == "swap rows":
            right[a][2], right[b][2] = right[b][2], right[a][2]
        elif kind == "swap columns":
            right[a][1], right[a][2] = right[a][2], right[a][1]
        l, r = _pair(con, f"id BIGINT, v {typ}, w {typ}", [f"({', '.join(x)})" for x in left],
                     [f"({', '.join(x)})" for x in right])
        want = {(str(k),) for k, in con.execute(
            "SELECT id FROM l JOIN r USING (id) WHERE l.v IS DISTINCT FROM r.v "
            "OR l.w IS DISTINCT FROM r.w").fetchall()}
        res = compare(l, r, ["id"], options=NATIVE)
        assert {d.key for d in res.diffs} == want, (kind, left, right)
        assert res.verdict == (DIFFERENT if want else SAME)


def _structure(run, dialect, cols, a, b, x, y, seed):
    """XOR and sum of the four hashes of rows (a, x), (b, y), (a, y), (b, x)."""
    h = [int(run(f"SELECT {dialect.native_hash(cols, seed)} FROM (SELECT {p} AS p, {q} AS q) t")) % 2**64
         for p, q in ((a, x), (b, y), (a, y), (b, x))]
    return h[0] ^ h[1] ^ h[2] ^ h[3], (h[0] + h[1] - h[2] - h[3]) % 2**64


@pytest.mark.parametrize("seed", [0, 1, 2])  # row, bucket and duplicate-check hashes
@pytest.mark.parametrize("typ", POOLS)
def test_the_hash_has_no_per_column_parts(typ, seed):
    con = _con()
    d = DuckDBDialect()
    lits = [f"CAST({v} AS {typ})" for v in (POOLS[typ] + ["NULL"])]
    cols = [('p', "", d.rule_type(typ)), ('q', "", d.rule_type(typ))]
    rng = random.Random(typ)
    for _ in range(10):
        a, b = rng.sample(lits, 2)
        x, y = rng.sample(lits, 2)
        assert 0 not in _structure(lambda q: con.execute(q).fetchone()[0], d, cols, a, b, x, y, seed)


def _cli(tmp_path, left: str, right: str, *args):
    con = _con()
    for name, sql in (("l", left), ("r", right)):
        con.execute(f"COPY ({sql}) TO '{tmp_path / name}.parquet' (FORMAT parquet)")
    out = {}
    for engine in ("sql", "bucket"):
        r = CliRunner().invoke(app, [str(tmp_path / "l.parquet"), str(tmp_path / "r.parquet"),
                                     "--json", "--engine", engine, *args])
        out[engine] = (r.exit_code, json.loads(r.stdout) if r.stdout.strip() else None)
    return out


# Two rows that traded their v: hash(id, v) summed as is gives both sides the same sum.
_SWAP_L = "SELECT * FROM (VALUES (28359340::BIGINT, 28359347::BIGINT), (28359341, 28360340)) t(id, v)"
_SWAP_R = "SELECT * FROM (VALUES (28359340::BIGINT, 28360340::BIGINT), (28359341, 28359347)) t(id, v)"


@pytest.mark.parametrize("left, right", [
    ("SELECT 1 AS id, 0::DECIMAL(38,2) AS v", "SELECT 1 AS id, (-0.01)::DECIMAL(38,2) AS v"),
    (f"SELECT 1 AS id, {_uuid(1 ^ (1 << 63), 1)}::UUID AS v",
     f"SELECT 1 AS id, {_uuid(2 ^ (1 << 63), 2)}::UUID AS v"),
    (_SWAP_L, _SWAP_R),
], ids=["decimal38", "uuid", "swapped rows"])
def test_cli_finds_the_difference(tmp_path, left, right):
    out = _cli(tmp_path, left, right, "-k", "id")
    assert out["sql"][0] == 1
    assert out["bucket"][0] == 1
    assert out["bucket"][1]["engine"]["used"] == "bucket"


def test_wide_keys_are_not_duplicates(tmp_path):
    """0 and -1 as DECIMAL(38,0) keys: with equal hashes the duplicate check refused the table."""
    sql = "SELECT * FROM (VALUES (0::DECIMAL(38,0), 1), (-1, 2), (18446744073709551617, 3)) t(id, v)"
    out = _cli(tmp_path, sql, sql, "-k", "id")
    assert [out[e][0] for e in ("sql", "bucket")] == [0, 0]
    two = "SELECT id AS k1, -id - 1 AS k2, v FROM (" + sql + ")"
    out = _cli(tmp_path, two, two, "-k", "k1", "-k", "k2")
    assert [out[e][0] for e in ("sql", "bucket")] == [0, 0]


@pytest.mark.parametrize("a, b", [("INTERVAL 1 DAY", "INTERVAL 24 HOUR + INTERVAL 1 SECOND"),
                                  ("TIME '00:00:00'", "TIME '00:00:01'"),
                                  ("[0::HUGEINT]", "[(-1)::HUGEINT]"),
                                  ("{'a': 0}", "{'a': -1}")])
def test_types_without_a_fingerprint_go_to_the_sql_engine(tmp_path, a, b):
    out = _cli(tmp_path, f"SELECT 1 AS id, {a} AS v", f"SELECT 1 AS id, {b} AS v", "-k", "id")
    assert [out[e][0] for e in ("sql", "bucket")] == [1, 1]
    assert out["bucket"][1]["engine"]["used"] == "sql"


def test_collision_bound_counts_both_ways_to_collide():
    con = _con()
    l, r = _pair(con, "id BIGINT, v INTEGER", ["(0, 1)", "(1, 1)", "(2, 1)"],
                 ["(0, 1)", "(1, 1)", "(2, 2)"])
    scan = scan_buckets(l, r, ["id"], options=EngineOptions(buckets=100003))
    assert (scan.nonempty, len(scan.differing)) == (3, 1)
    assert scan.collision_bound == 2 * 2.0**-63
    assert compare(l, r, ["id"], options=EngineOptions(buckets=100003)).collision_bound == 2 * 2.0**-63


# --- PostgreSQL's own hash -------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg_uri():
    srv, uri = start_postgres()
    yield uri


PG_POOLS = {
    "bigint": ["0", "-1", "1"], "numeric(38,2)": ["0", "-0.01", "184467440737095516.17"],
    "uuid": POOLS["UUID"][:3], "text": ["''", "'a'", "'N'", "'NULL'", "'a,b'", "'''N'''"],
    "double precision": ["0", "0.1", "'NaN'", "'Infinity'"], "bytea": ["''", "'\\x00'", "'N'"],
    "boolean": ["true", "false"], "date": ["'1970-01-01'", "'0001-01-01'"],
    "timestamp": ["'1970-01-01'", "'1970-01-01 00:00:00.000001'"],
}


def test_postgres_hash_has_no_per_column_parts(pg_uri):
    import psycopg

    d = PostgresDialect()
    rng = random.Random(1)
    with psycopg.connect(pg_uri, autocommit=True) as pc:
        for typ, pool in PG_POOLS.items():
            lits = [f"CAST({v} AS {typ})" for v in pool + ["NULL"]]
            cols = [(c, d.family(typ), d.rule_type(typ)) for c in "pq"]
            hashes = {pc.execute(f"SELECT {d.native_hash(cols, 0)} FROM (SELECT {p} AS p, {q} AS q) t"
                                 ).fetchone()[0] for p in lits for q in lits}
            assert len(hashes) == len(lits) ** 2, typ
            for seed in (0, 1, 2):
                a, b = rng.sample(lits, 2)
                x, y = rng.sample(lits, 2)
                assert 0 not in _structure(lambda q: pc.execute(q).fetchone()[0], d, cols, a, b, x, y,
                                           seed), typ


@pytest.mark.parametrize("fingerprint", ["native", "portable"])
def test_postgres_nondeterministic_collation(pg_uri, fingerprint):
    """Under a case-insensitive collation 'a' and 'A' are equal to hashtextextended() and to
    DISTINCT. The rules compare code points."""
    import psycopg

    with psycopg.connect(pg_uri, autocommit=True) as pc:
        try:
            pc.execute("CREATE COLLATION IF NOT EXISTS lsr_ci (provider = icu, "
                       "locale = 'und-u-ks-level2', deterministic = false)")
        except psycopg.Error as e:
            pytest.skip(f"this server has no ICU collations: {e}")
        for t, v in ((f"cl_{fingerprint}", "a"), (f"cr_{fingerprint}", "A")):
            pc.execute(f"DROP TABLE IF EXISTS {t}")
            pc.execute(f'CREATE TABLE {t} (id bigint, k text COLLATE lsr_ci, v text COLLATE lsr_ci)')
            pc.execute(f"INSERT INTO {t} VALUES (1, 'x', '{v}'), (2, 'X', 'same')")
    opts = EngineOptions(buckets=1, recheck=False, fingerprint=fingerprint, verify_key_unique=True)
    l, r = PostgresSide(pg_uri, f"cl_{fingerprint}"), PostgresSide(pg_uri, f"cr_{fingerprint}")
    try:
        by_id = compare(l, r, ["id"], options=opts)
        by_text = compare(l, r, ["k"], options=opts)  # keys 'x' and 'X' are two keys
    finally:
        l.close(); r.close()
    assert [(d.kind, d.key) for d in by_id.diffs] == [("changed", ("1",))]
    assert [(d.kind, d.key) for d in by_text.diffs] == [("changed", ("x",))]
