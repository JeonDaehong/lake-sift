"""Correctness probes: tiny tables whose right answer is known, run through reladiff
(hashdiff, the cross-database algorithm) and through a naive DuckDB full pull.

Verdicts: ok | FALSE_SAME (a real difference was reported as equal — the dangerous one)
| FALSE_DIFF (equal data reported as different) | ERROR.
The server timezone is Asia/Seoul (see setup_host.sh) on purpose.
"""
from __future__ import annotations

import time

from common import conn, emit, q, uri

OUT = "accuracy.jsonl"

# name: (ddl_a, ddl_b, insert_a, insert_b, key_col, extra_cols, truth_keys, note, threads, rows_for_segmentation)
CASES = {
    "float_sum_rounding": ("id int primary key, v float8", None,
        "(1, 0.1::float8 + 0.2::float8)", "(1, 0.3::float8)", "id", ["v"], {1},
        "0.1+0.2 vs 0.3 differ by 5.5e-17 (strict equality says different)"),
    "float_rel_1e13": ("id int primary key, v float8", None,
        "(1, 1.0000000000001)", "(1, 1.0)", "id", ["v"], {1}, "relative diff 1e-13"),
    "float_abs_1e6": ("id int primary key, v float8", None,
        "(1, 1234.000001)", "(1, 1234.000002)", "id", ["v"], {1}, "diff in 6th decimal"),
    "float_negzero": ("id int primary key, v float8", None,
        "(1, '-0'::float8)", "(1, 0::float8)", "id", ["v"], set(), "IEEE: -0 == 0"),
    "float_nan": ("id int primary key, v float8", None,
        "(1, 'NaN'), (2, 'NaN')", "(1, 'NaN'), (2, 0)", "id", ["v"], {2}, "NaN==NaN same; NaN vs 0 differ"),
    "decimal_scale": ("id int primary key, v numeric(10,2)", "id int primary key, v numeric(12,4)",
        "(1, 1.10), (2, 1.10)", "(1, 1.1000), (2, 1.1001)", "id", ["v"], {2}, "same value, different declared scale"),
    "null_vs_empty": ("id int primary key, a text, b text", None,
        "(1, NULL, 'x')", "(1, '', 'x')", "id", ["a", "b"], {1}, "NULL vs empty string"),
    "null_vs_literal_null_text": ("id int primary key, a text, b text", None,
        "(1, NULL, 'x')", "(1, '<null>', 'x')", "id", ["a", "b"], {1}, "NULL vs the text '<null>'"),
    "separator_collision": ("id int primary key, a text, b text", None,
        "(1, 'a|', 'b')", "(1, 'a', '|b')", "id", ["a", "b"], {1}, "('a|','b') vs ('a','|b')"),
    "int_vs_bigint": ("id int primary key, v int", "id int primary key, v bigint",
        "(1, 5)", "(1, 5)", "id", ["v"], set(), "same value, different int width"),
    "ts_precision": ("id int primary key, v timestamp(3)", "id int primary key, v timestamp(6)",
        "(1, '2024-01-01 00:00:00.123')", "(1, '2024-01-01 00:00:00.123456')", "id", ["v"], {1},
        "sub-ms difference; tool may normalize to the coarser precision"),
    "dup_key": ("id int, v text", "id int primary key, v text",
        "(1, 'x'), (1, 'x'), (2, 'y')", "(1, 'x'), (2, 'y')", "id", ["v"], {1}, "left has key 1 twice"),
}


# Identical filler rows (ids 1000..6000) so the table is larger than the bisection
# threshold: otherwise reladiff downloads the whole tiny table and never relies on its
# segment checksum, which is the code path these cases are meant to exercise.
FILLER = {
    "id int primary key, v float8": "SELECT i, i::float8 / 3 FROM generate_series(1000, 6000) i",
    "id int primary key, v numeric(10,2)": "SELECT i, (i / 7.0)::numeric(10,2) FROM generate_series(1000, 6000) i",
    "id int primary key, a text, b text": "SELECT i, 'f' || i, 'g' || i FROM generate_series(1000, 6000) i",
    "id int primary key, v int": "SELECT i, i FROM generate_series(1000, 6000) i",
    "id int primary key, v timestamp(3)": "SELECT i, timestamp '2024-01-01' + make_interval(secs => i) FROM generate_series(1000, 6000) i",
    "id int, v text": "SELECT i, 'f' || i FROM generate_series(1000, 6000) i",
}


def setup_case(name, ddl_a, ddl_b, ins_a, ins_b):
    for db, ddl, ins in (("bench_a", ddl_a, ins_a), ("bench_b", ddl_b or ddl_a, ins_b)):
        q(db, f"DROP TABLE IF EXISTS acc_{name}")
        q(db, f"CREATE TABLE acc_{name} ({ddl})")
        q(db, f"INSERT INTO acc_{name} VALUES {ins}")
        filler = FILLER.get(ddl_a)
        if filler:
            q(db, f"INSERT INTO acc_{name} {filler}")


def setup_big_cases():
    """Cases that need many rows so the hashdiff actually segments and threads."""
    # timestamptz: identical instants, one real diff at id 77777 (reladiff#96 shape)
    for db in ("bench_a", "bench_b"):
        q(db, "DROP TABLE IF EXISTS acc_tstz")
        q(db, "CREATE TABLE acc_tstz (id int primary key, v timestamptz)")
        q(db, "INSERT INTO acc_tstz SELECT i, timestamptz '2024-03-10 01:30:00+00' + make_interval(mins => i) FROM generate_series(1,200000) i")
    q("bench_b", "UPDATE acc_tstz SET v = v + interval '1 second' WHERE id = 77777")
    # text key, different collation on each side; one real diff
    words = "SELECT i, (CASE WHEN i % 2 = 0 THEN 'a' ELSE 'B' END) || chr(65 + (i*7919) % 58) || md5(i::text) AS k FROM generate_series(1,200000) i"
    for db, coll in (("bench_a", '"C"'), ("bench_b", '"und-x-icu"')):
        q(db, "DROP TABLE IF EXISTS acc_collation")
        q(db, f"CREATE TABLE acc_collation (k text COLLATE {coll} primary key, v int)")
        q(db, f"INSERT INTO acc_collation SELECT k, i FROM ({words}) s")
    key = q("bench_a", "SELECT k FROM acc_collation WHERE v = 4242")[0][0]
    q("bench_b", "UPDATE acc_collation SET v = -1 WHERE v = 4242")
    return {"tstz": ("id", ["v"], {77777}, "same instants, server TZ Asia/Seoul, 8 threads"),
            "collation": ("k", ["v"], {key}, "text key: C collation vs ICU collation")}


def run_reladiff(table, key, extra, threads):
    import reladiff
    from reladiff import Algorithm
    t1 = reladiff.connect_to_table(uri("bench_a"), table, key, thread_count=threads)
    t2 = reladiff.connect_to_table(uri("bench_b"), table, key, thread_count=threads)
    res = reladiff.diff_tables(t1, t2, extra_columns=tuple(extra), algorithm=Algorithm.HASHDIFF,
                               threaded=threads > 1, max_threadpool_size=threads,
                               bisection_threshold=1024, bisection_factor=8)
    return {r[1][0] for r in res}


def run_duckdb(table, key, extra):
    import duckdb
    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute("ATTACH 'dbname=bench_a host=/var/run/postgresql user=postgres' AS a (TYPE postgres, READ_ONLY)")
    con.execute("ATTACH 'dbname=bench_b host=/var/run/postgresql user=postgres' AS b (TYPE postgres, READ_ONLY)")
    cmp = " OR ".join(f"x.{c} IS DISTINCT FROM y.{c}" for c in extra)
    rows = con.execute(f"SELECT coalesce(x.{key}, y.{key}) FROM a.public.{table} x FULL JOIN b.public.{table} y "
                       f"ON x.{key} = y.{key} WHERE x.{key} IS NULL OR y.{key} IS NULL OR {cmp}").fetchall()
    return {r[0] for r in rows}


def verdict(found, truth):
    norm = {str(x) for x in found}
    t = {str(x) for x in truth}
    if norm == t:
        return "ok"
    if t - norm:
        return "FALSE_SAME"
    return "FALSE_DIFF"


def main():
    jobs = []
    for name, (da, db_, ia, ib, key, extra, truth, note) in CASES.items():
        setup_case(name, da, db_, ia, ib)
        jobs.append((f"acc_{name}", key, extra, truth, note, 1))
    for name, (key, extra, truth, note) in setup_big_cases().items():
        jobs.append((f"acc_{name}", key, extra, truth, note, 8))
    for table, key, extra, truth, note, threads in jobs:
        for tool, fn in (("reladiff-0.6.0-hashdiff", lambda: run_reladiff(table, key, extra, threads)),
                         ("duckdb-pull-is-distinct", lambda: run_duckdb(table, key, extra))):
            t0 = time.time()
            try:
                found = fn(); v = verdict(found, truth); err = None
            except Exception as e:
                found, v, err = set(), "ERROR", f"{type(e).__name__}: {e}"[:300]
            emit(OUT, {"case": table, "tool": tool, "verdict": v, "note": note, "threads": threads,
                       "truth": sorted(map(str, truth)), "found": sorted(map(str, found))[:10],
                       "error": err, "secs": round(time.time() - t0, 2)})


if __name__ == "__main__":
    main()
