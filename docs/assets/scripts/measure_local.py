# SPDX-License-Identifier: Apache-2.0
"""Measure the numbers on the README cards, on one ordinary PC (no cloud).

Every value written to docs/assets/data/local-measurements.json comes from a run of this
script; the cards and charts (make_cards.py) read only that file.

    pip install -e ".[dev]" numpy psutil
    python docs/assets/scripts/measure_local.py          # ~10 minutes, needs ~6 GB free disk

What it measures (each timing is the median of --repeat runs, in a fresh process):

1. scaling   `lake-sift left.parquet right.parquet -k order_id` at 100k, 1M, 3M and 10M rows
             per side (5 columns, 0.1% of rows changed), wall time and peak memory of the
             process. Also 1M rows of Parquet against the same data as a Delta table.
2. phases    the 10M-row Parquet diff through the Python API, split into: start-up and
             imports, diff() (read + join + counts), printing the sample rows.
3. preview   a 5,000,000-row Iceberg table (local SQLite catalog) built from 10 appends;
             `--preview` between the last two snapshots: wall time, bytes the process read
             while the command ran (OS I/O counter, after imports), and the table's size.
4. tests     the full pytest suite: passed / failed / skipped.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs" / "assets" / "data" / "local-measurements.json"

CHILD = r'''
import json, os, sys, time
t0 = time.perf_counter()
import psutil
proc = psutil.Process()
for m in os.environ.get("LS_PREIMPORT", "").split(","):
    if m:
        __import__(m)
from lakesift.cli import main_entry
t_import = time.perf_counter()
io0 = proc.io_counters()
sys.argv = ["lake-sift"] + sys.argv[1:]
code = 0
try:
    main_entry()
except SystemExit as e:
    code = e.code if isinstance(e.code, int) else 1
t_end = time.perf_counter()
io1 = proc.io_counters()
mem = proc.memory_info()
peak = getattr(mem, "peak_wset", None)
if peak is None:
    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
sys.stdout.flush()
with open(os.environ["LS_METRICS"], "w") as f:
    json.dump({"exit": code, "import_s": t_import - t0, "command_s": t_end - t_import,
               "read_bytes": io1.read_bytes - io0.read_bytes, "peak_rss_mb": peak / 2**20}, f)
'''

PHASES = r'''
import io, json, os, sys, time
t0 = time.perf_counter()
from rich.console import Console
from lakesift import diff, ParquetSource
from lakesift.render.human import render_human
t1 = time.perf_counter()
with diff(ParquetSource(sys.argv[1]), ParquetSource(sys.argv[2]), key=["order_id"]) as r:
    s = r.summary()
    t2 = time.perf_counter()
    render_human(r, console=Console(file=io.StringIO(), width=100))
    t3 = time.perf_counter()
with open(os.environ["LS_METRICS"], "w") as f:
    json.dump({"imports_s": t1 - t0, "diff_s": t2 - t1, "render_s": t3 - t2, "summary": s}, f)
'''


def os_name() -> str:
    if os.name == "nt":  # platform.release() says "10" on Windows 11; the build number tells them apart
        build = int(platform.version().split(".")[-1])
        return f"Windows {11 if build >= 22000 else platform.release()}"
    return f"{platform.system()} {platform.release()}"


def machine() -> dict:
    import psutil

    cpu = platform.processor()
    if os.name == "nt":
        try:
            cpu = subprocess.run(
                ["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name"],
                capture_output=True, text=True, timeout=30).stdout.strip() or cpu
        except OSError:
            pass
    import duckdb
    import pyarrow

    from lakesift import __version__

    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True,
                            text=True).stdout.strip()
    return {
        "cpu": cpu, "logical_cpus": os.cpu_count(), "ram_gb": round(psutil.virtual_memory().total / 2**30),
        "os": os_name(), "python": platform.python_version(),
        "lake_sift": __version__, "commit": commit, "duckdb": duckdb.__version__, "pyarrow": pyarrow.__version__,
        "date": time.strftime("%Y-%m-%d"),
    }


def write_pair(np, pa, pq, root: Path, n: int, tag: str) -> tuple[Path, Path, int]:
    rng = np.random.default_rng(n)
    order_id = np.arange(1, n + 1, dtype=np.int64)
    cols = {
        "order_id": order_id,
        "customer_id": rng.integers(1, 100_000, n),
        "status": np.array(["paid", "shipped", "delivered", "refunded"])[rng.integers(0, 4, n)],
        "amount": rng.integers(100, 90_000, n) / 100.0,
        "created_at": (np.datetime64("2026-01-01") + rng.integers(0, 300 * 86400, n).astype("timedelta64[s]"))
        .astype("datetime64[us]"),
    }
    left = pa.table(cols)
    amount = cols["amount"].copy()
    changed = rng.choice(n, size=max(1, n // 1000), replace=False)
    amount[changed] += 0.01
    right = left.set_column(3, "amount", pa.array(np.round(amount, 2)))
    lp, rp = root / f"{tag}_left.parquet", root / f"{tag}_right.parquet"
    pq.write_table(left, lp)
    pq.write_table(right, rp)
    return lp, rp, len(changed)


def run_child(code: str, args: list[str], cwd: Path, env_extra: dict | None = None) -> dict:
    metrics = cwd / "_metrics.json"
    env = dict(os.environ, LS_METRICS=str(metrics), PYTHONIOENCODING="utf-8", COLUMNS="100")
    env.update(env_extra or {})
    t0 = time.perf_counter()
    p = subprocess.run([sys.executable, "-c", code, *args], cwd=cwd, env=env, capture_output=True,
                       text=True, encoding="utf-8")
    wall = time.perf_counter() - t0
    if not metrics.exists():
        raise RuntimeError(f"child failed: {p.stderr[-2000:]}")
    m = json.loads(metrics.read_text())
    metrics.unlink()
    m["wall_s"] = wall
    m["stdout_head"] = p.stdout.splitlines()[:3]
    return m


def median_of(runs: list[dict], key: str) -> float:
    return statistics.median(r[key] for r in runs)


def scaling(np, pa, pq, work: Path, sizes: list[int], repeat: int) -> list[dict]:
    out = []
    for n in sizes:
        lp, rp, changed = write_pair(np, pa, pq, work, n, f"s{n}")
        runs = [run_child(CHILD, [lp.name, rp.name, "-k", "order_id"], work) for _ in range(repeat)]
        rec = {"rows": n, "changed_rows": changed, "format": "parquet-parquet",
               "wall_s": median_of(runs, "wall_s"), "peak_rss_mb": max(r["peak_rss_mb"] for r in runs),
               "walls": [round(r["wall_s"], 3) for r in runs], "exit": runs[0]["exit"],
               "first_line": runs[0]["stdout_head"][:1]}
        print("scaling", rec)
        out.append(rec)
        if n == 1_000_000:
            from deltalake import write_deltalake

            write_deltalake(str(work / "delta_right"), pq.read_table(rp))
            runs = [run_child(CHILD, [lp.name, "delta:delta_right", "-k", "order_id"], work) for _ in range(repeat)]
            rec = {"rows": n, "changed_rows": changed, "format": "parquet-delta",
                   "wall_s": median_of(runs, "wall_s"), "peak_rss_mb": max(r["peak_rss_mb"] for r in runs),
                   "walls": [round(r["wall_s"], 3) for r in runs], "exit": runs[0]["exit"],
                   "first_line": runs[0]["stdout_head"][:1]}
            print("scaling", rec)
            out.append(rec)
        if n != max(sizes):
            lp.unlink()
            rp.unlink()
    return out


def phases(work: Path, n: int, repeat: int) -> dict:
    runs = [run_child(PHASES, [f"s{n}_left.parquet", f"s{n}_right.parquet"], work) for _ in range(repeat)]
    rec = {"rows": n, **{k: median_of(runs, k) for k in ("imports_s", "diff_s", "render_s", "wall_s")},
           "summary": runs[0]["summary"]}
    print("phases", rec)
    return rec


def preview(np, pa, work: Path, repeat: int, rows_per_commit: int = 500_000, commits: int = 10) -> dict:
    from pyiceberg.catalog.sql import SqlCatalog

    wh = work / "warehouse"
    wh.mkdir()
    uri = f"sqlite:///{(work / 'catalog.db').as_posix()}"
    wh_uri = "file://" + str(wh).replace("\\", "/")  # pyiceberg wants file://C:/..., not file:///C:/...
    cat = SqlCatalog("demo", uri=uri, warehouse=wh_uri)
    cat.create_namespace("sales")
    rng = np.random.default_rng(1)
    schema = pa.schema([("order_id", pa.int64()), ("status", pa.string()), ("amount", pa.float64())])
    table = cat.create_table("sales.orders", schema=schema)
    for i in range(commits):
        n = rows_per_commit
        ids = np.arange(i * n + 1, (i + 1) * n + 1, dtype=np.int64)
        table.append(pa.table({"order_id": ids,
                               "status": np.array(["paid", "shipped"])[rng.integers(0, 2, n)],
                               "amount": rng.integers(100, 90_000, n) / 100.0}, schema=schema))
    snaps = [s.snapshot_id for s in table.refresh().snapshots()]
    data_bytes = sum(f.stat().st_size for f in wh.rglob("*.parquet"))
    meta_bytes = sum(f.stat().st_size for f in wh.rglob("*") if f.is_file() and f.suffix in (".json", ".avro"))
    env = {"PYICEBERG_CATALOG__DEMO__TYPE": "sql", "PYICEBERG_CATALOG__DEMO__URI": uri,
           "PYICEBERG_CATALOG__DEMO__WAREHOUSE": wh_uri,
           "LS_PREIMPORT": "duckdb,pyarrow,pyiceberg.catalog.sql,pyiceberg.io.pyarrow,lakesift.sources.iceberg,"
                           "lakesift.preview,sqlalchemy"}
    args = [f"iceberg:demo/sales.orders@{snaps[-2]}", f"iceberg:demo/sales.orders@{snaps[-1]}", "-k", "order_id",
            "--preview"]
    runs = [run_child(CHILD, args, work, env) for _ in range(repeat)]
    rec = {"rows_total": rows_per_commit * commits, "rows_added_by_change": rows_per_commit,
           "commits": commits, "data_bytes": data_bytes, "metadata_bytes_all_snapshots": meta_bytes,
           "command_s": median_of(runs, "command_s"), "wall_s": median_of(runs, "wall_s"),
           "read_bytes": statistics.median(r["read_bytes"] for r in runs), "exit": runs[0]["exit"],
           "output": runs[0]["stdout_head"]}
    print("preview", rec)
    return rec


def tests() -> dict:
    t0 = time.perf_counter()
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"], cwd=ROOT,
                       capture_output=True, text=True, encoding="utf-8")
    tail = p.stdout.strip().splitlines()[-1]
    counts = {k: int(v) for v, k in re.findall(r"(\d+) (passed|failed|skipped|error)", tail)}
    failed = re.findall(r"^FAILED (\S+)", p.stdout, flags=re.M)
    rec = {"summary": tail, **counts, "failed_tests": failed, "seconds": round(time.perf_counter() - t0, 1)}
    print("tests", rec)
    return rec


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--sizes", default="100000,1000000,3000000,10000000")
    ap.add_argument("--skip-tests", action="store_true")
    args = ap.parse_args()

    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    work = Path(tempfile.mkdtemp(prefix="lake-sift-measure-"))
    try:
        sizes = [int(s) for s in args.sizes.split(",")]
        result = {"machine": machine(), "repeat": args.repeat}
        result["scaling"] = scaling(np, pa, pq, work, sizes, args.repeat)
        result["phases"] = phases(work, max(sizes), args.repeat)
        result["preview"] = preview(np, pa, work, args.repeat)
        if not args.skip_tests:
            result["tests"] = tests()
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(OUT)
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
