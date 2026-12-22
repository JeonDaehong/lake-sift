# reladiff baseline

Reproduces the reladiff baseline measurements. Raw results are in `results/`.

Needs a disposable Ubuntu 24.04 host (8 vCPU / 32 GB was used; an EC2 Spot instance with
`shutdown -h +180` in user-data and terminate-on-shutdown). Run as root from this directory:

```bash
bash setup_host.sh        # PostgreSQL 16 (local socket, no passwords), venv with reladiff 0.6.0
./run_all.sh              # scale runs (1M, 10M), accuracy probes, in-flight scenario
./run_extra.sh            # reladiff again with PGTZ=UTC (separates reladiff#96 from speed)
```

Scripts: `gen.py` (tables + truth), `run_scale.py` (one timed run per process), `accuracy.py`
(known-answer probes), `inflight.py` (writes + lagged replica during the diff, plus a re-check
prototype). Results are JSON lines in `results/`. No credentials are used or stored; the
server is reached over its unix socket.
