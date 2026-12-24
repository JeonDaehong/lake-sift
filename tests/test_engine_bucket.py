"""Bucket-hash engine: equals a brute-force comparison, never says "same" when a real difference
persists, counts its scans, and classifies rows that change during the comparison."""

from __future__ import annotations

import datetime as dt
import decimal
import itertools

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from lakesift.engine import (DIFFERENT, SAME, UNKNOWN, DuckDBSide, EngineError, EngineOptions,
                             PostgresSide, compare)
from lakesift.engine import normalize as n

from engine_support import brute_force, engine_sets, start_postgres

COLS = ["id", "a", "f", "s"]
TYPES = "id BIGINT, a INTEGER, f DOUBLE, s VARCHAR"
MODES = [n.M_EXACT, n.M_EXACT, n.M_FLOAT, n.M_TEXT]

texts = st.sampled_from(["", "N", "a|b", "<null>", "1:N", "é", "x", "y", None])
floats = st.one_of(st.none(), st.sampled_from([0.0, -0.0, 0.1, 0.1 + 0.2, 0.3, float("nan"),
                                               float("inf"), 1e308, 2.0 ** 53]))
ints = st.one_of(st.none(), st.integers(-5, 5))
rows_st = st.dictionaries(st.integers(0, 60), st.tuples(ints, floats, texts), max_size=40)


def _table(con, name, rows):
    con.execute(f"CREATE OR REPLACE TABLE {name} ({TYPES})")
    if rows:
        con.executemany(f"INSERT INTO {name} VALUES (?, ?, ?, ?)", [list(r) for r in rows])


def _check(result, lrows, rrows, allow_duplicates=False):
    want = brute_force(lrows, rrows, [0], [1, 2, 3], [n.M_EXACT], [n.M_EXACT], MODES[1:], MODES[1:],
                       allow_duplicates=allow_duplicates)
    got = engine_sets(result, COLS[1:])
    assert got == want
    any_diff = any(want)
    assert result.verdict == (DIFFERENT if any_diff else SAME)


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(left=rows_st, right=rows_st, buckets=st.integers(1, 40),
       fingerprint=st.sampled_from(["native", "portable"]), text_key=st.booleans())
def test_engine_equals_brute_force(left, right, buckets, fingerprint, text_key):
    con = duckdb.connect()
    lrows = [(k, *v) for k, v in sorted(left.items())]
    rrows = [(k, *v) for k, v in sorted(right.items())]
    _table(con, "l", lrows)
    _table(con, "r", rrows)
    if text_key:  # exercise the hashed bucket path instead of key mod B
        for t in ("l", "r"):
            con.execute(f"ALTER TABLE {t} ALTER id TYPE VARCHAR")
    opts = EngineOptions(buckets=buckets, fingerprint=fingerprint)
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opts)
    assert res.fingerprint == fingerprint
    _check(res, lrows, rrows)
    swapped = compare(DuckDBSide(con, "r"), DuckDBSide(con, "l"), ["id"], options=opts)
    assert sorted(d.key for d in swapped.of_kind("added")) == sorted(d.key for d in res.of_kind("removed"))
    assert sorted(d.key for d in swapped.of_kind("removed")) == sorted(d.key for d in res.of_kind("added"))


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(base=st.lists(st.tuples(st.integers(0, 8), ints, texts), max_size=25),
       extra=st.lists(st.tuples(st.integers(0, 8), ints, texts), max_size=6),
       drop=st.sets(st.integers(0, 24), max_size=5))
def test_duplicates_are_a_multiset(base, extra, drop):
    con = duckdb.connect()
    lrows = [(k, a, None, s) for k, a, s in base]
    rrows = [r for i, r in enumerate(lrows) if i not in drop] + [(k, a, None, s) for k, a, s in extra]
    _table(con, "l", lrows)
    _table(con, "r", rrows)
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                  options=EngineOptions(buckets=3, allow_duplicates=True))
    _check(res, lrows, rrows, allow_duplicates=True)


def test_result_does_not_depend_on_bucket_count():
    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT i AS id, i % 7 AS a, i * 0.5 AS f, 'v' || i AS s FROM range(3000) t(i)")
    con.execute("CREATE TABLE r AS SELECT * FROM l")
    con.execute("UPDATE r SET s = 'changed' WHERE id IN (5, 2500)")
    con.execute("DELETE FROM r WHERE id = 77")
    con.execute("INSERT INTO r VALUES (5000, 1, 1.0, 'new')")
    seen = set()
    for b in (1, 2, 17, 500, 4096):
        res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                      options=EngineOptions(buckets=b))
        seen.add(tuple(sorted((d.kind, d.key, d.detail) for d in res.diffs)))
    assert len(seen) == 1 and len(next(iter(seen))) == 4


# -- accuracy cases from the reladiff baseline (bench/reladiff_baseline) ----------------------


def _pair(con, ddl, left, right):
    con.execute(f"CREATE OR REPLACE TABLE l ({ddl})")
    con.execute(f"CREATE OR REPLACE TABLE r ({ddl})")
    for t, rows in (("l", left), ("r", right)):
        con.executemany(f"INSERT INTO {t} VALUES ({', '.join('?' * len(rows[0]))})", rows)
    return compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=EngineOptions(buckets=4))


@pytest.mark.parametrize("ddl,left,right,verdict", [
    # reladiff false "same": "a|b","c" vs "a","b|c" collide under concat with '|'.
    ("id INT, x VARCHAR, y VARCHAR", [(1, "a|b", "c")], [(1, "a", "b|c")], DIFFERENT),
    # reladiff false "same": NULL vs the literal string '<null>'.
    ("id INT, x VARCHAR", [(1, None)], [(1, "<null>")], DIFFERENT),
    # reladiff error: NULL vs empty string.
    ("id INT, x VARCHAR", [(1, None)], [(1, "")], DIFFERENT),
    # reladiff false "same": ms vs µs precision is a real difference.
    ("id INT, t TIMESTAMP", [(1, dt.datetime(2024, 1, 1, 0, 0, 0, 123000))],
     [(1, dt.datetime(2024, 1, 1, 0, 0, 0, 123456))], DIFFERENT),
    # Float compared exactly: a 1e-13 relative change is a difference (reladiff rounds it away).
    ("id INT, f DOUBLE", [(1, 1.0)], [(1, 1.0 + 1e-13)], DIFFERENT),
    # Same value at different scales is the same; a real 8th-digit change is not.
    ("id INT, d DECIMAL(18,8)", [(1, decimal.Decimal("1.10"))], [(1, decimal.Decimal("1.1"))], SAME),
    ("id INT, d DECIMAL(18,8)", [(1, decimal.Decimal("1.10"))], [(1, decimal.Decimal("1.10000001"))], DIFFERENT),
])
def test_accuracy_cases(ddl, left, right, verdict):
    assert _pair(duckdb.connect(), ddl, left, right).verdict == verdict


def test_text_keys_with_mixed_case_and_composite_collisions():
    con = duckdb.connect()
    con.execute("CREATE TABLE l (a VARCHAR, b VARCHAR, v INT)")
    con.execute("CREATE TABLE r (a VARCHAR, b VARCHAR, v INT)")
    con.executemany("INSERT INTO l VALUES (?, ?, ?)", [("1", "11", 1), ("B", "x", 2), ("a", "x", 3)])
    con.executemany("INSERT INTO r VALUES (?, ?, ?)", [("11", "1", 1), ("B", "x", 2), ("a", "x", 3)])
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["a", "b"], options=EngineOptions(buckets=2))
    assert [d.key for d in res.of_kind("removed")] == [("1", "11")]
    assert [d.key for d in res.of_kind("added")] == [("11", "1")]


def test_null_key_and_duplicate_key_are_errors():
    con = duckdb.connect()
    with pytest.raises(EngineError, match="NULL key"):
        _pair(con, "id INT, x INT", [(None, 1)], [(None, 1)])
    with pytest.raises(EngineError, match="duplicate"):
        _pair(con, "id INT, x INT", [(1, 1), (1, 1)], [(1, 1), (1, 2)])
    # Identical duplicates on both sides are multiset-equal: "same" without the optional check,
    # an error with it.
    assert _pair(con, "id INT, x INT", [(1, 1), (1, 1)], [(1, 1), (1, 1)]).verdict == SAME
    with pytest.raises(EngineError, match="duplicate"):
        compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                options=EngineOptions(buckets=4, verify_key_unique=True))


def test_missing_column_is_different_and_types_are_reported():
    con = duckdb.connect()
    con.execute("CREATE TABLE l (id INT, a BIGINT, b INT)")
    con.execute("CREATE TABLE r (id INT, a DOUBLE)")
    con.execute("INSERT INTO l VALUES (1, 9007199254740993, 1)")
    con.execute("INSERT INTO r VALUES (1, 9007199254740993)")
    res = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=EngineOptions(buckets=1))
    assert res.verdict == DIFFERENT and res.only_left_columns == ["b"]
    plan = res.to_dict()["columns"][0]
    assert plan["name"] == "a" and any("type differs" in t for t in plan["notes"])
    # 2**53 + 1 has no double: the cell differs, it is not rounded into "same"
    assert [d.kind for d in res.diffs] == ["changed"]


# -- cost: scans per side -------------------------------------------------------------------------


def test_scan_counts():
    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT i AS id, i AS a FROM range(20000) t(i)")
    con.execute("CREATE TABLE r AS SELECT * FROM l")
    opts = EngineOptions(bucket_rows=500, recheck=False)
    same = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opts)
    assert same.verdict == SAME and same.buckets == 40
    assert same.metrics["left"]["scans"] == same.metrics["right"]["scans"] == 1
    assert same.metrics["left"]["rows_fetched"] == 40  # one row per bucket, no table rows
    con.execute("UPDATE r SET a = -1 WHERE id = 3")
    one = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opts)
    assert one.fetch_mode == "buckets" and one.differing_buckets == 1
    assert one.metrics["left"]["scans"] == 2
    assert one.metrics["left"]["rows_fetched"] < 40 + 2 * 500 + 200
    rechecked = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"],
                        options=EngineOptions(bucket_rows=500, recheck=True))
    assert rechecked.metrics["left"]["scans"] == 3 and rechecked.verdict == DIFFERENT
    con.execute("UPDATE r SET a = -1 WHERE id % 50 = 0")  # 2% scattered: every bucket differs
    many = compare(DuckDBSide(con, "l"), DuckDBSide(con, "r"), ["id"], options=opts)
    assert many.fetch_mode == "all" and many.metrics["left"]["scans"] == 2
    assert len(many.diffs) == 401  # 400 scattered + id 3 from above


# -- data changing during the comparison ----------------------------------------------------------


def _live_pair(snapshot=False):
    con = duckdb.connect()
    con.execute("CREATE TABLE l AS SELECT i AS id, i AS a FROM range(200) t(i)")
    con.execute("CREATE TABLE r AS SELECT * FROM l")
    writer = con.cursor()
    return con, writer, DuckDBSide(con, "l", snapshot=snapshot), DuckDBSide(con, "r", snapshot=snapshot)


def test_in_flight_change_is_not_reported_as_a_difference():
    # Left got an update the right side has not replicated yet; it lands before the recheck.
    con, w, left, right = _live_pair()
    w.execute("UPDATE l SET a = -5 WHERE id = 10")
    phases = {"recheck": lambda: w.execute("UPDATE r SET a = -5 WHERE id = 10")}
    res = compare(left, right, ["id"], options=EngineOptions(buckets=8),
                  _hook=lambda p: phases.pop(p, lambda: None)())
    assert res.verdict == SAME and len(res.transient) == 1 and res.exit_code == 0


def test_persistent_difference_survives_recheck():
    con, w, left, right = _live_pair()
    w.execute("UPDATE l SET a = -5 WHERE id = 10")
    w.execute("UPDATE l SET a = -6 WHERE id = 11")
    phases = {"recheck": lambda: w.execute("UPDATE r SET a = -5 WHERE id = 10")}
    res = compare(left, right, ["id"], options=EngineOptions(buckets=8),
                  _hook=lambda p: phases.pop(p, lambda: None)())
    assert res.verdict == DIFFERENT and [d.key for d in res.diffs] == [("11",)]
    assert [d.key for d in res.transient] == [("10",)]


def test_still_moving_difference_is_unknown_not_same():
    con, w, left, right = _live_pair()
    w.execute("UPDATE l SET a = -5 WHERE id = 10")
    phases = {"recheck": lambda: w.execute("UPDATE l SET a = -7 WHERE id = 10")}
    res = compare(left, right, ["id"], options=EngineOptions(buckets=8),
                  _hook=lambda p: phases.pop(p, lambda: None)())
    assert res.verdict == UNKNOWN and res.exit_code == 2 and len(res.undetermined) == 1


def test_snapshot_pins_scan_and_fetch_together():
    # A write between the bucket scan and the row fetch must not leak into the fetch.
    con, w, left, right = _live_pair(snapshot=True)
    w.execute("UPDATE r SET a = -1 WHERE id = 3")
    phases = {"scanned": lambda: w.execute("UPDATE r SET a = -2 WHERE id = 3")}
    res = compare(left, right, ["id"], options=EngineOptions(buckets=8, recheck=False),
                  _hook=lambda p: phases.pop(p, lambda: None)())
    assert [(d.key, d.detail) for d in res.diffs] == [(("3",), (("a", "3", "-1"),))]


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(persistent=st.sets(st.integers(0, 199), max_size=6),
       in_flight=st.sets(st.integers(0, 199), max_size=6),
       moving=st.sets(st.integers(0, 199), max_size=4),
       snapshot=st.booleans(), buckets=st.integers(1, 30))
def test_changes_during_comparison_never_hide_a_persistent_difference(persistent, in_flight, moving,
                                                                     snapshot, buckets):
    in_flight -= persistent
    moving -= persistent | in_flight
    con, w, left, right = _live_pair(snapshot=snapshot)
    for k in persistent:
        w.execute("UPDATE l SET a = -1000 - id WHERE id = ?", [k])
    for k in in_flight | moving:
        w.execute("UPDATE l SET a = -2000 - id WHERE id = ?", [k])

    def at_recheck():
        for k in in_flight:  # replication catches up
            w.execute("UPDATE r SET a = -2000 - id WHERE id = ?", [k])
        for k in moving:  # still being written
            w.execute("UPDATE l SET a = -3000 - id WHERE id = ?", [k])

    phases = {"recheck": at_recheck}
    res = compare(left, right, ["id"], options=EngineOptions(buckets=buckets),
                  _hook=lambda p: phases.pop(p, lambda: None)())
    assert {int(d.key[0]) for d in res.diffs} == persistent  # no misses, no false diffs
    assert {int(d.key[0]) for d in res.transient} == in_flight
    assert {int(d.key[0]) for d in res.undetermined} == moving
    if persistent:
        assert res.verdict == DIFFERENT
    elif moving:
        assert res.verdict == UNKNOWN
    else:
        assert res.verdict == SAME


# -- Postgres <-> DuckDB ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg_uri():
    srv, uri = start_postgres()
    yield uri


PG_DDL = ("id bigint primary key, n numeric(20,6), f double precision, r real, s text, c char(4), "
          "t timestamp, tz timestamptz, d date, u uuid, b bytea, ok boolean")
DUCK_DDL = ("id BIGINT, n DECIMAL(20,6), f DOUBLE, r FLOAT, s VARCHAR, c VARCHAR, t TIMESTAMP, "
            "tz TIMESTAMPTZ, d DATE, u UUID, b BLOB, ok BOOLEAN")


def _mixed_rows(count):
    import uuid

    base = dt.datetime(2024, 3, 10, 1, 0, 0, 1)
    for i in range(count):
        yield (i, decimal.Decimal(i) / 7 if i % 11 else None, i * 0.1 if i % 13 else float("nan"),
               0.1 * (i % 5), ["", "a|b", "<null>", "é한", None][i % 5], ["ab", "x", None][i % 3],
               base + dt.timedelta(seconds=i, microseconds=i),
               (base + dt.timedelta(hours=i)).replace(tzinfo=dt.timezone.utc),
               dt.date(1969, 12, 1) + dt.timedelta(days=i), uuid.UUID(int=i), bytes([i % 256, 0]),
               bool(i % 2) if i % 7 else None)


def _load_both(pg_uri, rows):
    import psycopg

    with psycopg.connect(pg_uri, autocommit=True) as pc:
        pc.execute("DROP TABLE IF EXISTS mixed")
        pc.execute(f"CREATE TABLE mixed ({PG_DDL})")
        with pc.cursor() as cur:
            cur.executemany("INSERT INTO mixed VALUES (" + ", ".join(["%s"] * 12) + ")", rows)
        pc.execute("ANALYZE mixed")
    con = duckdb.connect()
    con.execute(f"CREATE TABLE mixed ({DUCK_DDL})")
    con.executemany("INSERT INTO mixed VALUES (" + ", ".join("?" * 12) + ")", [list(r) for r in rows])
    return con


def test_postgres_and_duckdb_agree_on_identical_data(pg_uri):
    rows = list(_mixed_rows(500))
    con = _load_both(pg_uri, rows)
    pg = PostgresSide(pg_uri, "mixed")
    try:
        res = compare(pg, DuckDBSide(con, "mixed"), ["id"], options=EngineOptions(bucket_rows=50))
    finally:
        pg.close()
    assert res.verdict == SAME, res.to_dict()["diffs"][:3]
    assert res.metrics["left"]["scans"] == 1 and res.metrics["left"]["bytes_per_scan_estimate"] > 0


def test_postgres_and_duckdb_find_exactly_the_injected_differences(pg_uri):
    rows = list(_mixed_rows(500))
    con = _load_both(pg_uri, rows)
    con.execute("UPDATE mixed SET f = f + 1e-12 WHERE id = 1")
    con.execute("UPDATE mixed SET t = t + INTERVAL 1 MICROSECOND WHERE id = 2")
    con.execute("UPDATE mixed SET s = NULL WHERE id = 3")  # was a non-NULL string
    con.execute("UPDATE mixed SET n = n + 0.000001 WHERE id = 4")
    con.execute("DELETE FROM mixed WHERE id = 5")
    pg = PostgresSide(pg_uri, "mixed")
    try:
        res = compare(pg, DuckDBSide(con, "mixed"), ["id"], options=EngineOptions(bucket_rows=50))
    finally:
        pg.close()
    changed = {d.key[0]: [c for c, _, _ in d.detail] for d in res.of_kind("changed")}
    assert changed == {"1": ["f"], "2": ["t"], "3": ["s"], "4": ["n"]}
    assert [d.key for d in res.of_kind("removed")] == [("5",)] and not res.of_kind("added")


def test_postgres_snapshot_holds_while_another_session_writes(pg_uri):
    import psycopg

    rows = list(_mixed_rows(200))
    con = _load_both(pg_uri, rows)
    writer = psycopg.connect(pg_uri, autocommit=True)
    writer.execute("UPDATE mixed SET s = 'first' WHERE id = 7")
    pg = PostgresSide(pg_uri, "mixed")
    phases = {"scanned": lambda: writer.execute("UPDATE mixed SET s = 'second' WHERE id = 7"),
              "recheck": lambda: writer.execute("UPDATE mixed SET s = 'third' WHERE id = 7")}
    try:
        res = compare(pg, DuckDBSide(con, "mixed", snapshot=True), ["id"],
                      options=EngineOptions(bucket_rows=20),
                      _hook=lambda p: phases.pop(p, lambda: None)())
    finally:
        pg.close()
        writer.close()
    # Pass 1 (one snapshot) saw 'first'; the recheck saw 'third': still moving -> unknown.
    assert res.verdict == UNKNOWN
    assert [d.detail for d in res.undetermined] == [(("s", "first", "<null>"),)]


def test_postgres_to_postgres_native_fingerprint(pg_uri):
    import psycopg

    rows = list(_mixed_rows(300))
    _load_both(pg_uri, rows)
    with psycopg.connect(pg_uri, autocommit=True) as pc:
        pc.execute("DROP TABLE IF EXISTS mixed2")
        pc.execute("CREATE TABLE mixed2 AS SELECT * FROM mixed")
        pc.execute("UPDATE mixed2 SET f = f + 1e-12 WHERE id = 9")
        pc.execute("DELETE FROM mixed2 WHERE id = 10")
    l, r = PostgresSide(pg_uri, "mixed"), PostgresSide(pg_uri, "mixed2")
    try:
        res = compare(l, r, ["id"], options=EngineOptions(bucket_rows=30, recheck=False))
    finally:
        l.close(); r.close()
    assert res.fingerprint == "native"
    assert [(d.kind, d.key) for d in res.diffs] == [("removed", ("10",)), ("changed", ("9",))]
    # A column whose type differs between the sides (same values, other scale) is not hashed
    # natively: the portable fingerprint compares values.
    with psycopg.connect(pg_uri, autocommit=True) as pc:
        pc.execute("ALTER TABLE mixed2 ALTER n TYPE numeric(30,10)")
    l, r = PostgresSide(pg_uri, "mixed"), PostgresSide(pg_uri, "mixed2")
    try:
        res = compare(l, r, ["id"], options=EngineOptions(bucket_rows=30, recheck=False))
    finally:
        l.close(); r.close()
    assert res.fingerprint == "portable"
    assert [(d.kind, d.key) for d in res.diffs] == [("removed", ("10",)), ("changed", ("9",))]


def test_postgres_native_fingerprint_ignores_server_output_settings(pg_uri):
    """The native fingerprint hashes the text Postgres prints. With bytea_output = 'escape' a
    bytea 'N' prints as N, the NULL mark, and a comma prints as the field separator; the
    session pins the output settings, so neither row pair below hashes alike."""
    import psycopg

    with psycopg.connect(pg_uri, autocommit=True) as pc:
        pc.execute("DROP TABLE IF EXISTS bl; DROP TABLE IF EXISTS br")
        pc.execute("CREATE TABLE bl (id bigint, a bytea, b bytea)")
        pc.execute("CREATE TABLE br (id bigint, a bytea, b bytea)")
        pc.execute("INSERT INTO bl VALUES (1, NULL, 'x'), (2, 'a,b', 'c')")
        pc.execute("INSERT INTO br VALUES (1, 'N', 'x'), (2, 'a', 'b,c')")
        db = pc.execute("SELECT current_database()").fetchone()[0]
        pc.execute(f'ALTER DATABASE "{db}" SET bytea_output = \'escape\'')
    try:
        l, r = PostgresSide(pg_uri, "bl"), PostgresSide(pg_uri, "br")
        try:
            res = compare(l, r, ["id"], options=EngineOptions(buckets=1, recheck=False))
        finally:
            l.close(); r.close()
    finally:
        with psycopg.connect(pg_uri, autocommit=True) as pc:
            pc.execute(f'ALTER DATABASE "{db}" RESET bytea_output')
    assert res.fingerprint == "native"
    assert res.verdict == DIFFERENT and sorted(d.key for d in res.diffs) == [("1",), ("2",)]


def test_postgres_exact_numbers_against_duckdb_doubles(pg_uri):
    """A Postgres bigint against a DuckDB double is compared exactly; a Postgres decimal against
    a float is refused, since Postgres prints no exact float digits."""
    import psycopg

    with psycopg.connect(pg_uri, autocommit=True) as pc:
        pc.execute("DROP TABLE IF EXISTS xn")
        pc.execute("CREATE TABLE xn (id bigint, v bigint, d numeric(10,2))")
        pc.execute("INSERT INTO xn VALUES (1, 9007199254740993, 1.5), (2, 4611686018427388928, 0), "
                   "(3, 9223372036854775807, 0)")
    con = duckdb.connect()
    con.execute("CREATE TABLE xd (id BIGINT, v DOUBLE, d DOUBLE)")
    con.execute("INSERT INTO xd VALUES (1, 9007199254740992, 1.5), (2, 4611686018427388928, 0), "
                "(3, 9223372036854775807, 0)")
    pg = PostgresSide(pg_uri, "xn")
    try:
        res = compare(pg, DuckDBSide(con, "xd"), ["id"], columns=["v"],
                      options=EngineOptions(buckets=2, recheck=False))
        # 2^53 + 1 and 2^63 - 1 have no double; 2^62 + 1024 has one
        assert sorted(d.key for d in res.diffs) == [("1",), ("3",)]
        with pytest.raises(EngineError, match="decimal"):
            compare(pg, DuckDBSide(con, "xd"), ["id"], columns=["d"],
                    options=EngineOptions(buckets=2, recheck=False))
    finally:
        pg.close()
