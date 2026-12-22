"""Generate the scale tables.

bench_a.t_<N>            : the reference table
bench_b.t_<N>_zero       : identical copy
bench_b.t_<N>_few        : 10 updates + 5 deletes + 5 inserts (20 differing keys)
bench_b.t_<N>_many       : ~1% of rows updated, scattered over the whole key space

Rows are generated deterministically from the id, so both databases get identical data
without a cross-database copy. Truth (the set of differing ids) is derivable from the
same predicates and is written to truth_<N>.json.
"""
from __future__ import annotations

import json
import random
import sys
import time

from common import q

ROW = """
SELECT i AS id,
       'k' || lpad(i::text, 12, '0')                         AS k,
       (i * 0.37)::float8 / 7                                AS f,
       round(((i % 100000) / 3.0)::numeric, 4)::numeric(18,4) AS d,
       timestamptz '2024-01-01 00:00:00+00' + make_interval(secs => i) AS ts,
       md5(i::text)                                          AS s,
       CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 1000)::int END AS n
FROM generate_series(1, {N}) AS g(i)
"""
DDL = "CREATE UNLOGGED TABLE {t} (id bigint PRIMARY KEY, k text, f float8, d numeric(18,4), ts timestamptz, s text, n int)"


def build(db: str, table: str, n: int):
    q(db, f"DROP TABLE IF EXISTS {table}")
    q(db, DDL.format(t=table))
    q(db, f"INSERT INTO {table} " + ROW.replace("{N}", str(n)))
    q(db, f"VACUUM ANALYZE {table}")


def main(n: int):
    t0 = time.time()
    build("bench_a", f"t_{n}", n)
    for sc in ("zero", "few", "many"):
        build("bench_b", f"t_{n}_{sc}", n)
    rnd = random.Random(42)
    upd = rnd.sample(range(1, n + 1), 15)
    few_upd, few_del = upd[:10], upd[10:]
    few_ins = list(range(n + 1, n + 6))
    tb = f"t_{n}_few"
    q("bench_b", f"UPDATE {tb} SET s = s || 'x' WHERE id = ANY(%s)", few_upd)
    q("bench_b", f"DELETE FROM {tb} WHERE id = ANY(%s)", few_del)
    ids = ",".join(map(str, few_ins))
    q("bench_b", f"INSERT INTO {tb} " + ROW.replace("generate_series(1, {N})", f"unnest(ARRAY[{ids}]::bigint[])"))
    # ~1% scattered: a hash of the id, not a contiguous range
    many_pred = "abs(hashint8(id)) % 100 = 7"
    q("bench_b", f"UPDATE t_{n}_many SET f = f + 1 WHERE {many_pred}")
    many_ids = [r[0] for r in q("bench_a", f"SELECT id FROM t_{n} WHERE {many_pred}")]
    truth = {"zero": [], "few": sorted(few_upd + few_del + few_ins), "many": sorted(many_ids)}
    with open(f"truth_{n}.json", "w") as f:
        json.dump(truth, f)
    size = q("bench_a", f"SELECT pg_total_relation_size('t_{n}')")[0][0]
    print(json.dumps({"gen": n, "secs": round(time.time() - t0, 1), "bytes_per_table": size,
                      "truth_counts": {k: len(v) for k, v in truth.items()}}))


if __name__ == "__main__":
    main(int(sys.argv[1]))
