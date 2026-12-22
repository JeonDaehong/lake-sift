#!/usr/bin/env bash
# Full baseline. Run as root on the prepared host from this directory:
#   sudo -u postgres env HOME=/tmp /opt/bench/bin/python ...  (wrapped below)
set -u
PY="/opt/bench/bin/python"
T="timeout"
run() { echo "## $*" >&2; sudo -u postgres env HOME=/tmp "$@"; }
for N in 1000000 10000000; do
  run $PY gen.py $N
  run $PY run_scale.py hash_cost $N
  for SC in zero few many; do
    run $T 1800 $PY run_scale.py reladiff $N $SC 8 || echo "{\"tool\":\"reladiff\",\"n\":$N,\"scenario\":\"$SC\",\"error\":\"timeout-or-crash rc=$?\"}" >> results.jsonl
    run $T 1800 $PY run_scale.py duckdb_pull $N $SC || true
  done
  run $T 1800 $PY run_scale.py reladiff $N few 1 || true
  run $T 1800 $PY run_scale.py py_stream $N few || true
  run $T 1800 $PY run_scale.py lakesift $N many || true
done
run $PY accuracy.py
run $T 900 $PY inflight.py 2000000 200 2 || true
run $T 900 $PY inflight.py 2000000 1000 5 || true
echo ALL_DONE
