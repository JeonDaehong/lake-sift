"""One measurement = one process (so peak RSS is per run).

  python run_scale.py reladiff <N> <scenario> <threads>
  python run_scale.py duckdb_pull <N> <scenario>
  python run_scale.py py_stream <N> <scenario>
  python run_scale.py hash_cost <N>

Each prints one JSON line and appends it to results.jsonl.
"""
from __future__ import annotations

import json
import resource
import sys
import time

from common import conn, emit, lo_bytes, q, stats_read, stats_reset, uri

COLS = ("k", "f", "d", "ts", "s", "n")
OUT = "results.jsonl"


def truth(n, sc):
    with open(f"truth_{n}.json") as f:
        return set(json.load(f)[sc])


def rss_mb():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def score(found: set, n: int, sc: str) -> dict:
    t = truth(n, sc)
    return {"truth": len(t), "reported_keys": len(found), "missed": len(t - found),
            "false_diff": len(found - t)}


def reladiff_run(n, sc, threads):
    import reladiff
    from reladiff import Algorithm

    t1 = reladiff.connect_to_table(uri("bench_a"), f"t_{n}", "id", thread_count=threads)
    t2 = reladiff.connect_to_table(uri("bench_b"), f"t_{n}_{sc}", "id", thread_count=threads)
    stats_reset()
    nb0 = lo_bytes()
    w0, c0 = time.time(), time.process_time()
    found = set()
    err = None
    try:
        res = reladiff.diff_tables(t1, t2, extra_columns=COLS, algorithm=Algorithm.HASHDIFF,
                                   threaded=threads > 1, max_threadpool_size=threads)
        for sign, row in res:
            found.add(int(row[0]))
    except Exception as e:  # record, do not hide
        err = f"{type(e).__name__}: {e}"[:300]
    wall, cpu = time.time() - w0, time.process_time() - c0
    rec = {"tool": "reladiff-0.6.0-hashdiff", "n": n, "scenario": sc, "threads": threads,
           "wall_s": round(wall, 2), "client_cpu_s": round(cpu, 2), "peak_rss_mb": rss_mb(),
           "error": err, "wire_mb": round((lo_bytes() - nb0) / 2**20, 1),
           **stats_read(), **score(found, n, sc)}
    emit(OUT, rec)


def duckdb_pull(n, sc):
    """Pull both tables whole into DuckDB (native code, no Python per row) and join."""
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute("ATTACH 'dbname=bench_a host=/var/run/postgresql user=postgres' AS a (TYPE postgres, READ_ONLY)")
    con.execute("ATTACH 'dbname=bench_b host=/var/run/postgresql user=postgres' AS b (TYPE postgres, READ_ONLY)")
    stats_reset()
    nb0 = lo_bytes()
    w0, c0 = time.time(), time.process_time()
    cmp = " OR ".join(f"x.{c} IS DISTINCT FROM y.{c}" for c in COLS)
    rows = con.execute(f"""
        SELECT coalesce(x.id, y.id) FROM a.public.t_{n} x FULL OUTER JOIN b.public.t_{n}_{sc} y
        ON x.id = y.id WHERE x.id IS NULL OR y.id IS NULL OR {cmp}""").fetchall()
    found = {int(r[0]) for r in rows}
    wall, cpu = time.time() - w0, time.process_time() - c0
    emit(OUT, {"tool": "duckdb-postgres-scanner-pull", "n": n, "scenario": sc, "threads": "auto",
               "wall_s": round(wall, 2), "client_cpu_s": round(cpu, 2), "peak_rss_mb": rss_mb(),
               "wire_mb": round((lo_bytes() - nb0) / 2**20, 1), **stats_read(), **score(found, n, sc)})


def py_stream(n, sc):
    """Pure-Python sorted merge over two server-side cursors (bounded memory)."""
    ca, cb = conn("bench_a"), conn("bench_b")
    ca.autocommit = cb.autocommit = False
    stats_reset()
    w0, c0 = time.time(), time.process_time()
    sel = "SELECT id, " + ", ".join(COLS) + " FROM {} ORDER BY id"
    xa = ca.cursor(name="xa"); xa.itersize = 20000; xa.execute(sel.format(f"t_{n}"))
    xb = cb.cursor(name="xb"); xb.itersize = 20000; xb.execute(sel.format(f"t_{n}_{sc}"))
    found = set()
    ra, rb = next(xa, None), next(xb, None)
    while ra is not None or rb is not None:
        if rb is None or (ra is not None and ra[0] < rb[0]):
            found.add(ra[0]); ra = next(xa, None)
        elif ra is None or rb[0] < ra[0]:
            found.add(rb[0]); rb = next(xb, None)
        else:
            if ra != rb:
                found.add(ra[0])
            ra, rb = next(xa, None), next(xb, None)
    wall, cpu = time.time() - w0, time.process_time() - c0
    ca.rollback(); cb.rollback()
    emit(OUT, {"tool": "python-psycopg2-sorted-merge", "n": n, "scenario": sc, "threads": 1,
               "wall_s": round(wall, 2), "client_cpu_s": round(cpu, 2), "peak_rss_mb": rss_mb(),
               **stats_read(), **score(found, n, sc)})


def hash_cost(n):
    """Cost of the in-database pieces of a hash-bisection engine, on one full table."""
    concat = "concat_ws('|', id::text, k, f::text, d::text, ts::text, s, n::text)"
    exprs = {
        "count_only": "count(*)",
        "md5_sum60 (reladiff-style)": f"sum(('x' || substr(md5({concat}), 18))::bit(60)::bigint)",
        "hashtextextended_sum": f"sum(hashtextextended({concat}, 0)::numeric)",
        "hashtextextended_xor": f"bit_xor(hashtextextended({concat}, 0))",
    }
    c = conn("bench_a")
    cur = c.cursor()
    cur.execute("SET max_parallel_workers_per_gather = 4")
    for name, e in exprs.items():
        for rep in range(2):  # 2nd rep is warm cache
            t0 = time.time()
            cur.execute(f"SELECT {e} FROM t_{n}")
            cur.fetchall()
            el = time.time() - t0
        emit(OUT, {"tool": "pg-hash-cost", "n": n, "expr": name, "warm_wall_s": round(el, 2),
                   "ns_per_row": round(el / n * 1e9, 1)})


def lakesift(n, sc):
    """Current lake-sift (0.6.0 from PyPI, DuckDB engine) on Parquet exports of the tables."""
    import subprocess
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres;")
    con.execute("ATTACH 'dbname=bench_a host=/var/run/postgresql user=postgres' AS a (TYPE postgres, READ_ONLY)")
    con.execute("ATTACH 'dbname=bench_b host=/var/run/postgresql user=postgres' AS b (TYPE postgres, READ_ONLY)")
    con.execute(f"COPY a.public.t_{n} TO '/tmp/a_{n}.parquet' (FORMAT parquet)")
    con.execute(f"COPY b.public.t_{n}_{sc} TO '/tmp/b_{n}_{sc}.parquet' (FORMAT parquet)")
    con.close()
    cmd = ["/usr/bin/time", "-v", "/opt/bench/bin/lake-sift", f"/tmp/a_{n}.parquet",
           f"/tmp/b_{n}_{sc}.parquet", "--key", "id", "--summary"]
    w0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True)
    wall = time.time() - w0
    rss = [l for l in p.stderr.splitlines() if "Maximum resident" in l]
    emit(OUT, {"tool": "lake-sift-0.6.0-parquet", "n": n, "scenario": sc, "wall_s": round(wall, 2),
               "exit": p.returncode, "peak_rss_mb": round(int(rss[0].split()[-1]) / 1024, 1) if rss else None,
               "stdout": p.stdout.strip()[:200]})


if __name__ == "__main__":
    mode, *a = sys.argv[1:]
    if mode == "reladiff":
        reladiff_run(int(a[0]), a[1], int(a[2]))
    elif mode == "duckdb_pull":
        duckdb_pull(int(a[0]), a[1])
    elif mode == "py_stream":
        py_stream(int(a[0]), a[1])
    elif mode == "lakesift":
        lakesift(int(a[0]), a[1])
    elif mode == "hash_cost":
        hash_cost(int(a[0]))
