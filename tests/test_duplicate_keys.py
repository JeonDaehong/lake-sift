"""The duplicate-key check of the bucket engine: when a unique index in PostgreSQL makes it
needless, that it runs in every other case, and that two keys with one hash are not duplicates.

Each PostgreSQL case that must be checked holds real duplicates where the table can hold them. The
table is also compared with itself: all buckets match, so only the check itself can find them, and
one that was skipped by mistake would end as "identical", exit 0.
"""

from __future__ import annotations

import collections
import json
import random
import threading

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from engine_support import pg_env, start_postgres
from lakesift import diff
from lakesift.cli import app
from lakesift.engine import DuckDBSide, EngineOptions, PostgresSide, bucket, compare, rustcore, scan_buckets
from lakesift.sources.parquet import ParquetSource

psycopg = pytest.importorskip("psycopg")
OPT = EngineOptions(recheck=False, verify_key_unique=True)


@pytest.fixture(scope="module")
def server():
    srv, uri = start_postgres()
    yield uri
    if srv is not None:
        srv.cleanup()


@pytest.fixture()
def pg(server, monkeypatch):
    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    with psycopg.connect(server, autocommit=True) as c:
        c.execute("DROP SCHEMA IF EXISTS dupk CASCADE")
        c.execute("CREATE SCHEMA dupk")
        c.execute("SET search_path = dupk")
        yield c
        c.execute("DROP SCHEMA IF EXISTS dupk CASCADE")


def _cli(*args):
    r = CliRunner().invoke(app, [*map(str, args), "--json"])
    return r, (json.loads(r.stdout)["engine"] if r.exit_code in (0, 1) else None)


def _file(tmp_path, sql: str):
    path = tmp_path / "f.parquet"
    duckdb.sql(sql).write_parquet(str(path))
    return path


ONE_TO_100 = "SELECT i::BIGINT AS id, i::BIGINT AS v FROM range(1, 101) t(i)"
FILL = "INSERT INTO t SELECT i, i FROM generate_series(1, 100) i"
DUP = "INSERT INTO t VALUES (7, 7)"

# -- the index makes the check needless ------------------------------------------------------------

UNIQUE = {
    "primary key": ("id bigint PRIMARY KEY, v bigint", None, "t_pkey"),
    "unique constraint": ("id bigint UNIQUE, v bigint", None, "t_id_key"),
    "unique index": ("id bigint, v bigint", "CREATE UNIQUE INDEX u ON t (id)", "u"),
    "included column": ("id bigint, v bigint", "CREATE UNIQUE INDEX u ON t (id) INCLUDE (v)", "u"),
    "descending": ("id bigint, v bigint", "CREATE UNIQUE INDEX u ON t (id DESC NULLS LAST)", "u"),
    "integer": ("id integer PRIMARY KEY, v bigint", None, "t_pkey"),
    "numeric": ("id numeric(12,2) PRIMARY KEY, v bigint", None, "t_pkey"),
}


@pytest.mark.parametrize("case", UNIQUE)
def test_a_unique_index_replaces_the_check(pg, tmp_path, case):
    columns, extra, name = UNIQUE[case]
    pg.execute(f"CREATE TABLE t ({columns})")
    pg.execute(FILL)
    if extra:
        pg.execute(extra)
    f = _file(tmp_path, ONE_TO_100)
    r, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert info["duplicate_key_check"] == {"left": "every row",
                                           "right": f"not needed: unique index {name}"}
    assert f"right not needed: unique index {name}" in " ".join(r.stderr.split())
    assert info["rows"] == {"left": 100, "right": 100} and info["differing_buckets"] == 0
    pg.execute("UPDATE t SET v = 0 WHERE id = 5")
    r, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 1 and "unique index" in info["duplicate_key_check"]["right"]


@pytest.mark.parametrize("typ,value", [
    ("text", "'k' || i"), ("varchar(20)", "'k' || i"), ("char(9)", "'k' || i"),
    ("uuid", "md5(i::text)::uuid"), ("date", "date '2020-01-01' + i"),
    ("timestamp", "timestamp '2020-01-01' + i * interval '1 us'"),
    ("timestamptz", "timestamptz '2020-01-01 00:00+00' + i * interval '1 us'"),
    ("bytea", "decode(md5(i::text), 'hex')")])
def test_other_types_of_key(pg, typ, value):
    for t in ("t", "u"):
        pg.execute(f"CREATE TABLE {t} AS SELECT ({value})::{typ} AS id, i AS v FROM generate_series(1, 100) i")
    pg.execute("CREATE UNIQUE INDEX one ON t (id)")
    r, info = _cli("postgres:dupk.t", "postgres:dupk.u", "-k", "id")
    assert info["duplicate_key_check"] == {"left": "not needed: unique index one", "right": "every row"}
    pg.execute("INSERT INTO u SELECT id, v FROM u WHERE v = 3")
    r, _ = _cli("postgres:dupk.t", "postgres:dupk.u", "-k", "id")
    assert r.exit_code == 2 and "right has duplicate keys" in r.stderr


def test_an_index_on_part_of_the_key_is_enough_but_not_one_on_more(pg, tmp_path):
    pg.execute("CREATE TABLE t (id bigint PRIMARY KEY, v bigint)")
    pg.execute(FILL)
    f = _file(tmp_path, ONE_TO_100)
    _, info = _cli(f, "postgres:dupk.t", "-k", "id,v")
    assert info["duplicate_key_check"]["right"] == "not needed: unique index t_pkey"
    pg.execute("ALTER TABLE t DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (id, v)")
    pg.execute("INSERT INTO t VALUES (7, 8)")
    r, _ = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 2 and "right has duplicate keys" in r.stderr


# -- anything else is checked ----------------------------------------------------------------------

CHECKED = {
    "no index": ["CREATE TABLE t (id bigint, v bigint)", FILL, DUP],
    "not unique": ["CREATE TABLE t (id bigint, v bigint)", FILL, DUP, "CREATE INDEX ON t (id)"],
    "partial": ["CREATE TABLE t (id bigint, v bigint)", FILL, DUP,
                "CREATE UNIQUE INDEX ON t (id) WHERE id <> 7"],
    "expression": ["CREATE TABLE t (id bigint, v bigint)", FILL, "INSERT INTO t VALUES (7, 1000)",
                   "CREATE UNIQUE INDEX ON t ((id + v))"],
    "key and expression": ["CREATE TABLE t (id bigint, v bigint)", FILL, "INSERT INTO t VALUES (7, 1000)",
                           "CREATE UNIQUE INDEX ON t (id, (v + 1))"],
    "another column": ["CREATE TABLE t (id bigint, v bigint)", FILL, "INSERT INTO t VALUES (7, 1000)",
                       "CREATE UNIQUE INDEX ON t (v)"],
    "child table": ["CREATE TABLE t (id bigint PRIMARY KEY, v bigint)", FILL,
                    "CREATE TABLE c () INHERITS (t)", "INSERT INTO c VALUES (7, 7)"],
    "view": ["CREATE TABLE x (id bigint PRIMARY KEY, v bigint)",
             "INSERT INTO x SELECT i, i FROM generate_series(1, 100) i",
             "CREATE VIEW t AS SELECT * FROM x UNION ALL SELECT 7, 7"],
}


def _setup(pg, statements):
    for s in statements:
        pg.execute(s)


@pytest.mark.parametrize("case", CHECKED)
def test_real_duplicates_are_found(pg, tmp_path, case):
    _setup(pg, CHECKED[case])
    f = _file(tmp_path, ONE_TO_100)
    for args in ((f, "postgres:dupk.t"), ("postgres:dupk.t", f), ("postgres:dupk.t",) * 2):
        r, _ = _cli(*args, "-k", "id")
        assert r.exit_code == 2 and "has duplicate keys" in r.stderr


def test_an_index_that_failed_to_build_is_not_trusted(pg, tmp_path):
    _setup(pg, ["CREATE TABLE t (id bigint, v bigint)", FILL, DUP])
    with pytest.raises(psycopg.errors.UniqueViolation):
        pg.execute("CREATE UNIQUE INDEX CONCURRENTLY broken ON t (id)")
    assert pg.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = 'broken'::regclass").fetchone() == (False,)
    for left in (_file(tmp_path, ONE_TO_100), "postgres:dupk.t"):
        r, _ = _cli(left, "postgres:dupk.t", "-k", "id")
        assert r.exit_code == 2 and "has duplicate keys" in r.stderr


@pytest.mark.parametrize("statements", [
    ["CREATE TABLE t (id bigint UNIQUE DEFERRABLE INITIALLY IMMEDIATE, v bigint)", FILL],
    ["CREATE TABLE t (id bigint PRIMARY KEY, v bigint) PARTITION BY RANGE (id)",
     "CREATE TABLE t1 PARTITION OF t FOR VALUES FROM (0) TO (1000)", FILL],
    ["CREATE TABLE t (id double precision PRIMARY KEY, v bigint)", FILL],
], ids=["deferrable", "partitioned", "float"])
def test_indexes_that_are_not_relied_on(pg, tmp_path, statements):
    _setup(pg, statements)
    r, info = _cli(_file(tmp_path, ONE_TO_100), "postgres:dupk.t", "-k", "id")
    assert r.exit_code in (0, 1) and info["used"] == "bucket"
    assert info["duplicate_key_check"] == {"left": "every row", "right": "every row"}


def test_an_operator_class_other_than_the_default_is_not_relied_on(pg):
    for t in ("t", "u"):
        pg.execute(f"CREATE TABLE {t} AS SELECT 'k' || i AS id FROM generate_series(1, 100) i")
        pg.execute(f"CREATE UNIQUE INDEX ON {t} (id text_pattern_ops)")
    _, info = _cli("postgres:dupk.t", "postgres:dupk.u", "-k", "id")
    assert info["duplicate_key_check"] == {"left": "every row", "right": "every row"}


def test_a_key_that_is_converted_is_checked(pg, tmp_path):
    """Different integers can be one double, so uniqueness of the column proves nothing here."""
    _setup(pg, ["CREATE TABLE t (id bigint PRIMARY KEY, v bigint)", FILL])
    f = _file(tmp_path, "SELECT i::DOUBLE AS id, i::BIGINT AS v FROM range(1, 101) t(i)")
    _, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert info["duplicate_key_check"]["right"] == "every row"


def test_null_keys_are_still_refused(pg, tmp_path):
    """A unique index allows any number of NULLs."""
    _setup(pg, ["CREATE TABLE t (id bigint UNIQUE, v bigint)", FILL, "INSERT INTO t VALUES (NULL, 1), (NULL, 2)"])
    r, _ = _cli(_file(tmp_path, ONE_TO_100), "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 2 and "2 row(s) with NULL in key columns" in " ".join(r.stderr.split())


def test_allow_duplicates_does_not_check(pg, tmp_path):
    _setup(pg, CHECKED["no index"])
    r, info = _cli(_file(tmp_path, ONE_TO_100), "postgres:dupk.t", "-k", "id", "--allow-duplicates")
    assert r.exit_code == 1 and "duplicate_key_check" not in info


@pytest.mark.parametrize("option", [["--rename", "k=id"], ["--latest-by", "v"], ["--deleted-flag", "gone"]])
def test_options_that_change_the_rows_check_what_is_left(pg, tmp_path, option):
    """With these the rows are read and compared in DuckDB, which checks them itself."""
    name = "k" if option[0] == "--rename" else "id"
    pg.execute(f"CREATE TABLE t ({name} bigint PRIMARY KEY, v bigint, gone boolean)")
    pg.execute("INSERT INTO t SELECT i, i, false FROM generate_series(1, 100) i")
    f = _file(tmp_path, "SELECT i::BIGINT AS id, i::BIGINT AS v, false AS gone FROM range(1, 101) t(i)")
    r, info = _cli("postgres:dupk.t", f, "-k", "id", *option)
    assert r.exit_code == 0 and info["used"] == "sql" and "duplicate_key_check" not in info
    duckdb.sql("SELECT 7::BIGINT AS id, 7::BIGINT AS v, false AS gone FROM range(2)").write_parquet(str(f))
    r, _ = _cli("postgres:dupk.t", f, "-k", "id", *option)
    assert r.exit_code == 2


# -- the table and the index change meanwhile ------------------------------------------------------

def _during(monkeypatch, action):
    """Run ``action`` right after the index was looked up, before the scan."""
    real = PostgresSide.unique_index

    def unique_index(self, columns):
        found = real(self, columns)
        action(found)
        return found

    monkeypatch.setattr(PostgresSide, "unique_index", unique_index)


@pytest.mark.parametrize("against", ["file", "itself"])
def test_a_child_table_attached_after_the_index_was_seen(pg, tmp_path, monkeypatch, against):
    """The snapshot does not show the new child in the catalog, but the scan reads its rows."""
    _setup(pg, ["CREATE TABLE t (id bigint PRIMARY KEY, v bigint)", FILL,
                "CREATE TABLE c (id bigint NOT NULL, v bigint)", "INSERT INTO c VALUES (7, 7)"])

    def attach(found):
        assert found[0] == "t_pkey"
        looked_up.append(found)
        if len(looked_up) == (1 if against == "file" else 2):  # both sides have looked by now
            pg.execute("ALTER TABLE c INHERIT t")
            attached.set()
        assert attached.wait(20)

    looked_up, attached = [], threading.Event()
    _during(monkeypatch, attach)
    left = _file(tmp_path, ONE_TO_100) if against == "file" else "postgres:dupk.t"
    r, _ = _cli(left, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 2 and "has duplicate keys" in r.stderr


def test_the_index_cannot_be_dropped_and_duplicates_are_not_seen_meanwhile(pg, tmp_path, monkeypatch):
    _setup(pg, ["CREATE TABLE t (id bigint, v bigint)", FILL, "CREATE UNIQUE INDEX u ON t (id)"])
    pg.execute("SET lock_timeout = '200ms'")

    def drop(found):
        assert found[0] == "u"
        with pytest.raises(psycopg.errors.LockNotAvailable):
            pg.execute("DROP INDEX u")
        # not blocked by our lock at first: marks the index invalid, then waits for us
        with pytest.raises(psycopg.errors.LockNotAvailable):
            pg.execute("DROP INDEX CONCURRENTLY u")
        assert pg.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = 'u'::regclass").fetchone() == (False,)

    _during(monkeypatch, drop)
    f = _file(tmp_path, ONE_TO_100)
    r, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 0 and "unique index u" in info["duplicate_key_check"]["right"]
    monkeypatch.undo()


def test_without_one_snapshot_the_index_is_not_relied_on(pg, server):
    _setup(pg, ["CREATE TABLE t (id bigint PRIMARY KEY, v bigint)", FILL])
    for snapshot, how in ((True, "not needed: unique index t_pkey"), (False, "every row")):
        a, b = (PostgresSide(server, "t", schema="dupk", snapshot=snapshot) for _ in range(2))
        try:
            scan = scan_buckets(a, b, ["id"], options=OPT)
            assert scan.key_check == {"left": how, "right": how}
            assert compare(a, b, ["id"], options=OPT).key_uniqueness == (
                f"left: {how}; right: {how}" if snapshot else "verified on all rows")
        finally:
            a.close(), b.close()


# -- the separate query counts what the scan counted -----------------------------------------------

KEYS = {"id": ("bigint", ["1", "2", "-3", "NULL"]),
        "s": ("text", ["'a'", "'A'", "'a '", "''", "'N'", "'it''s'", "'a'',''b'", "NULL"]),
        "m": ("numeric(9,3)", ["1", "1.0", "1.001", "NULL"]),
        "f": ("double precision", ["0", "'-0'", "'NaN'", "1.5", "NULL"])}


@pytest.mark.parametrize("seed", range(20))
def test_random_keys_are_counted_like_in_python(pg, server, seed):
    rng = random.Random(seed)
    key = rng.sample(list(KEYS), rng.choice([1, 1, 2, 3]))
    rows = [tuple(rng.choice(KEYS[k][1]) for k in key) for _ in range(rng.choice([1, 8, 40]))]
    same = {"1.0": "1", "'-0'": "0"}
    want = sum(c - 1 for c in collections.Counter(tuple(same.get(v, v) for v in r) for r in rows).values())
    cols = ", ".join(f"{k} {KEYS[k][0]}" for k in key)
    values = ", ".join(f"({', '.join(r)})" for r in rows)
    con = duckdb.connect()
    for run in (pg.execute, con.execute):
        run(f"CREATE TABLE t ({cols})".replace("numeric", "DECIMAL"))
        run(f"INSERT INTO t VALUES {values}")
    for strategy in ("portable", "native", "typed"):
        a = DuckDBSide(con, "t")
        opt = EngineOptions(recheck=False, verify_key_unique=True, fingerprint=strategy)
        assert scan_buckets(a, DuckDBSide(con, "t"), key, options=opt).duplicate_keys["left"] == want
        for p in ([1], [1, 5]):
            _parts_agree(con, key, strategy, p[-1], want)
    b = PostgresSide(server, "t", schema="dupk")
    c = PostgresSide(server, "t", schema="dupk")
    try:
        for strategy in ("portable", "native"):
            opt = EngineOptions(recheck=False, verify_key_unique=True, fingerprint=strategy)
            assert scan_buckets(b, c, key, options=opt).duplicate_keys == {"left": want, "right": want}
    finally:
        b.close(), c.close()


def _parts_agree(con, key, strategy, parts, want):
    side = DuckDBSide(con, "t")
    keys, cols, _, _ = bucket._plans(side, side, key, None, ())
    sql = bucket._SideSQL(side, key, keys, cols, left=True, strategy=strategy)
    assert sum(con.execute(sql.exact_duplicates_sql(i, parts)).fetchone()[0] for i in range(parts)) == want


# -- two keys with the same 64 bits ----------------------------------------------------------------

@pytest.mark.parametrize("key_parts", [1, 3])
@pytest.mark.parametrize("right_type", ["VARCHAR", "INTEGER"], ids=["native", "typed"])
def test_keys_with_one_hash_are_not_duplicates(tmp_path, monkeypatch, right_type, key_parts):
    """DuckDB tells keys apart by a 64-bit hash; here by one of 5 values."""
    v = {"VARCHAR": "i::VARCHAR", "INTEGER": "i::INTEGER"}
    left, right = tmp_path / "l.parquet", tmp_path / "r.parquet"
    lv = v["VARCHAR"] if right_type == "VARCHAR" else "i::BIGINT"
    duckdb.sql(f"SELECT 'k' || i AS id, {lv} AS v FROM range(1000) t(i)").write_parquet(str(left))
    duckdb.sql(f"SELECT 'k' || i AS id, {v[right_type]} AS v FROM range(1000) t(i)").write_parquet(str(right))
    monkeypatch.setattr(bucket._SideSQL, "_key_id", lambda self: "(hash(id) % 5)")
    monkeypatch.setattr(bucket, "_key_parts", lambda rows, memory: key_parts)

    def run():
        with diff(ParquetSource(str(left)), ParquetSource(str(right)), ["id"], engine="bucket") as r:
            return r.engine

    info = run()
    assert info["used"] == "bucket" and info["differing_buckets"] == 0
    assert info["fingerprint"] == ("native" if right_type == "VARCHAR" else "typed")
    duckdb.sql(f"SELECT 'k' || (i % 999) AS id, {v[right_type]} AS v FROM range(1000) t(i)").write_parquet(str(right))
    with pytest.raises(core.DiffError, match="right has duplicate keys"):
        run()
    # the count itself, over every part
    con = duckdb.connect()
    con.execute(f"CREATE VIEW l AS SELECT * REPLACE ('k' || (substr(id, 2)::INT % 700) AS id) FROM '{left}'")
    con.execute(f"CREATE VIEW r AS FROM '{left}'")
    scan = scan_buckets(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=OPT)
    assert scan.duplicate_keys == {"left": 300, "right": 0}


def test_postgres_keys_with_one_hash_are_not_duplicates(pg, tmp_path, monkeypatch):
    pg.execute("CREATE TABLE t AS SELECT 'k' || i AS id, i AS v FROM generate_series(1, 100) i")
    f = _file(tmp_path, "SELECT 'k' || i AS id, i::INTEGER AS v FROM range(1, 101) t(i)")
    asked = []

    def one_hash(self):
        asked.append(1)
        return "SELECT count(*) - 5 FROM dupk.t"

    monkeypatch.setattr(bucket._SideSQL, "key_hash_sql", one_hash)
    r, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 0 and asked and info["duplicate_key_check"]["right"] == "every row"
    pg.execute("INSERT INTO t VALUES ('k7', 7)")
    r, _ = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 2 and "right has duplicate keys" in r.stderr


@pytest.mark.skipif(rustcore.load()[0] is None, reason="no Rust core")
def test_the_rust_core_is_not_the_last_word_either(pg, tmp_path, monkeypatch):
    module = rustcore.load()[0]

    def scan_md5(*a, **k):
        found, dups = module.scan_md5(*a, **k)
        return found, dups + 1  # two different keys with one hash

    fake = type("M", (), {"scan_md5": staticmethod(scan_md5), "Unsupported": module.Unsupported})
    pg.execute("CREATE TABLE t AS SELECT 'k' || i AS id, i AS v FROM generate_series(1, 100) i")
    f = _file(tmp_path, "SELECT 'k' || i AS id, i::INTEGER AS v FROM range(1, 101) t(i)")
    monkeypatch.setattr(rustcore, "load", lambda: (fake, None))
    r, info = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 0 and info["fingerprint_by"]["left"] == "rust"
    duckdb.sql("SELECT 'k' || greatest(i, 2) AS id, i::INTEGER AS v FROM range(1, 101) t(i)").write_parquet(str(f))
    r, _ = _cli(f, "postgres:dupk.t", "-k", "id")
    assert r.exit_code == 2 and "left has duplicate keys" in r.stderr
