#!/usr/bin/env bash
# Second pass, after run_all.sh: reladiff threaded with the session zone forced to UTC
# (PGTZ=UTC), to separate its speed from the reladiff#96 time-zone false diffs.
set -u
PY="/opt/bench/bin/python"
while ! grep -q ALL_DONE run.log; do sleep 20; done
run() { echo "## $*" >&2; sudo -u postgres env HOME=/tmp PGTZ=UTC "$@"; }
for N in 1000000 10000000; do
  for SC in zero few many; do
    run timeout 1800 $PY run_scale.py reladiff $N $SC 8 || true
  done
done
echo EXTRA_DONE
