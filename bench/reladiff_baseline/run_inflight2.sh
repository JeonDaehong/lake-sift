#!/usr/bin/env bash
# Fourth pass: the in-flight scenario with the session zone forced to UTC, so that only
# in-flight rows (not reladiff#96) can show up as false differences.
while ! grep -q ACC_DONE acc.log; do sleep 15; done
for cfg in "200 2" "1000 5" "50 1"; do
  set -- $cfg
  sudo -u postgres env HOME=/tmp PGTZ=UTC timeout 900 /opt/bench/bin/python inflight.py 2000000 $1 $2 || true
done
echo INFLIGHT2_DONE
