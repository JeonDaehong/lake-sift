#!/usr/bin/env bash
# Fifth pass: corrected probes (filler rows for checksum path; deterministic inserts).
mv accuracy.jsonl accuracy_v1_tiny_tables.jsonl 2>/dev/null
mv inflight.jsonl inflight_v1_nondeterministic_insert.jsonl 2>/dev/null
sudo -u postgres env HOME=/tmp /opt/bench/bin/python accuracy.py
sudo -u postgres env HOME=/tmp PGTZ=UTC /opt/bench/bin/python accuracy.py
for cfg in "200 2" "1000 5" "50 1"; do
  set -- $cfg
  sudo -u postgres env HOME=/tmp PGTZ=UTC timeout 900 /opt/bench/bin/python inflight.py 2000000 $1 $2 || true
done
echo PASS5_DONE
