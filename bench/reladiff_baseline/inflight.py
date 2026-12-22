"""Comparing a table that is still being written to (replication with lag).

A writer keeps applying INSERT / UPDATE / DELETE to side A; a replicator applies the same
operation to side B `lag` seconds later (an async replica). 50 rows on B were changed
beforehand and never fixed: those are the only *real* differences. Everything else that
gets reported is an in-flight row.

We run reladiff (hashdiff, 8 threads) while the writer runs and count:
  false_diff = reported keys that are not real differences
  missed     = real differences not reported
Then we prototype a "re-check" pass (a design candidate, not a reladiff feature): re-read
the reported keys on both sides after `lag+1` s, twice, while writes continue:
  equal now                              -> in_flight
  still different, A row unchanged       -> confirmed
  A row changed between re-reads         -> undetermined
"""
from __future__ import annotations

import queue
import random
import sys
import threading
import time

from common import conn, emit, q, uri
from gen import ROW, DDL

OUT = "inflight.jsonl"
COLS = ("k", "f", "d", "ts", "s", "n")


def build(n):
    for db in ("bench_a", "bench_b"):
        q(db, "DROP TABLE IF EXISTS t_live")
        q(db, DDL.format(t="t_live"))
        q(db, "INSERT INTO t_live " + ROW.replace("{N}", str(n)))
        q(db, "VACUUM ANALYZE t_live")
    planted = random.Random(7).sample(range(1, n + 1), 50)
    q("bench_b", "UPDATE t_live SET s = 'PLANTED' WHERE id = ANY(%s)", planted)
    return set(planted)


class Writer:
    def __init__(self, n, planted, rate, lag):
        self.n, self.planted, self.rate, self.lag = n, planted, rate, lag
        self.stop = threading.Event()
        self.q: queue.Queue = queue.Queue()
        self.touched: set[int] = set()
        self.ops = {"insert": 0, "update": 0, "delete": 0}
        self.next_id = n + 1
        self.max_apply_delay = 0.0  # how far the replica fell behind its nominal lag
        self.rnd = random.Random(99)

    def _op(self):
        r = self.rnd.random()
        if r < 0.3:
            i = self.next_id; self.next_id += 1
            return "insert", i, f"INSERT INTO t_live (id,k,f,d,ts,s,n) VALUES ({i},'new',1.5,1.5,timestamptz '2025-01-01 00:00:00+00','ins',1)"
        while True:
            i = self.rnd.randint(1, self.n)
            if i not in self.planted:
                break
        if r < 0.85:
            v = self.rnd.getrandbits(32)
            return "update", i, f"UPDATE t_live SET s = 'u{v}' WHERE id = {i}"
        return "delete", i, f"DELETE FROM t_live WHERE id = {i}"

    def run_a(self):
        c = conn("bench_a"); cur = c.cursor()
        period = 1.0 / self.rate
        while not self.stop.is_set():
            kind, i, sql = self._op()
            cur.execute(sql)
            self.touched.add(i); self.ops[kind] += 1
            self.q.put((time.time() + self.lag, sql))
            time.sleep(period)

    def run_b(self):
        c = conn("bench_b"); cur = c.cursor()
        while not (self.stop.is_set() and self.q.empty()):
            try:
                due, sql = self.q.get(timeout=0.2)
            except queue.Empty:
                continue
            d = due - time.time()
            if d > 0:
                time.sleep(d)
            else:
                self.max_apply_delay = max(self.max_apply_delay, -d)
            cur.execute(sql)


def row(cur, i):
    cur.execute("SELECT id, " + ",".join(COLS) + " FROM t_live WHERE id = %s", (i,))
    return cur.fetchone()


def recheck(keys, lag):
    ca, cb = conn("bench_a").cursor(), conn("bench_b").cursor()
    time.sleep(lag + 1)
    first = {i: (row(ca, i), row(cb, i)) for i in keys}
    pending = {i for i, (a, b) in first.items() if a != b}
    in_flight = set(keys) - pending
    time.sleep(lag + 1)
    confirmed, undetermined = set(), set()
    for i in pending:
        a2, b2 = row(ca, i), row(cb, i)
        if a2 == b2:
            in_flight.add(i)
        elif a2 == first[i][0]:
            confirmed.add(i)
        else:
            undetermined.add(i)
    return in_flight, confirmed, undetermined


def main(n, rate, lag):
    import reladiff
    from reladiff import Algorithm

    planted = build(n)
    w = Writer(n, planted, rate, lag)
    ta, tb = threading.Thread(target=w.run_a), threading.Thread(target=w.run_b)
    ta.start(); tb.start()
    time.sleep(lag + 1)  # let the replica fall behind first
    t1 = reladiff.connect_to_table(uri("bench_a"), "t_live", "id", thread_count=8)
    t2 = reladiff.connect_to_table(uri("bench_b"), "t_live", "id", thread_count=8)
    t0 = time.time()
    reported = {int(r[1][0]) for r in reladiff.diff_tables(
        t1, t2, extra_columns=COLS, algorithm=Algorithm.HASHDIFF, threaded=True, max_threadpool_size=8)}
    secs = time.time() - t0
    in_flight, confirmed, undetermined = recheck(reported, lag)
    w.stop.set(); ta.join(); tb.join()
    emit(OUT, {
        "n": n, "rate_ops_s": rate, "lag_s": lag,
        "replica_extra_delay_max_s": round(w.max_apply_delay, 1), "reladiff_wall_s": round(secs, 1), "writer_ops": w.ops,
        "real_diffs": len(planted), "reported": len(reported),
        "false_diff": len(reported - planted), "missed": len(planted - reported),
        "false_diff_touched_by_writer": len((reported - planted) & w.touched),
        "after_recheck": {"in_flight": len(in_flight), "confirmed": len(confirmed),
                          "undetermined": len(undetermined),
                          "false_diff": len(confirmed - planted),
                          "missed": len(planted - confirmed),
                          "real_marked_undetermined": len(undetermined & planted)},
    })


if __name__ == "__main__":
    main(int(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3]))
