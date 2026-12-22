#!/usr/bin/env bash
# Third pass: correctness probes, once the timing runs are finished (no interference).
while ! grep -q EXTRA_DONE extra.log; do sleep 15; done
sudo -u postgres env HOME=/tmp /opt/bench/bin/python accuracy.py
sudo -u postgres env HOME=/tmp PGTZ=UTC /opt/bench/bin/python accuracy.py
echo ACC_DONE
