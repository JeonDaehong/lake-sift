# SPDX-License-Identifier: Apache-2.0
"""Fill a real `lake-sift web` server with runs of a made-up migration, then screenshot it.

The scenario: a shop moves five tables from its old database (exported to Parquet) to a
Delta lakehouse. Each nightly load writes a new Delta version, and a check compares the
export with that version. Early loads have the usual problems; later loads fix most of
them, and one load breaks something again:

    orders     v0 1,204 rows not loaded, 37 amounts rounded  v1 amounts only  v2+ clean
    customers  v0 emails lower-cased, UK -> GB               v1 UK -> GB only  v2+ clean
    payments   v0 NULL payment_id (cannot compare)           v1 currency case  v2+ clean
    shipments  v0-v1 status renamed                          v2-v3 clean       v4 14 rows deleted
    products   clean every night

Nothing is drawn: the script starts `lake-sift web`, submits every comparison through the
same form a person would use (HTTP POST /runs), waits for each run, and screenshots the
pages with a local Chrome. Batches run a minute apart so the grid has one column per load.

    pip install -e ".[web,delta]" numpy playwright
    python docs/assets/scripts/make_web_demo.py            # ~6 minutes
    # -> docs/assets/web-{runs,grid,run}-{light,dark}.png

Set CHROME to a Chrome/Edge executable if it is not in the default Windows location.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

OUT = Path(__file__).resolve().parents[1]
PORT = 7499
BASE = f"http://127.0.0.1:{PORT}"
BATCHES = 5
SIZES = {"orders": 500_000, "customers": 80_000, "payments": 400_000, "shipments": 300_000, "products": 3_000}
KEYS = {"orders": "order_id", "customers": "customer_id", "payments": "payment_id",
        "shipments": "shipment_id", "products": "sku"}


def legacy_tables(np, pa):
    rng = np.random.default_rng(42)
    t = {}
    n = SIZES["orders"]
    t["orders"] = {
        "order_id": np.arange(1, n + 1),
        "customer_id": rng.integers(1, SIZES["customers"], n),
        "status": np.array(["paid", "shipped", "delivered", "refunded"])[rng.integers(0, 4, n)],
        "amount": rng.integers(100, 90_000, n) / 100.0,
    }
    n = SIZES["customers"]
    t["customers"] = {
        "customer_id": np.arange(1, n + 1),
        "email": np.array([f"Customer{i}@Example.com" for i in range(1, n + 1)]),
        "country": np.array(["KR", "US", "UK", "DE", "JP"])[rng.integers(0, 5, n)],
    }
    n = SIZES["payments"]
    t["payments"] = {
        "payment_id": np.arange(1, n + 1),
        "order_id": rng.integers(1, SIZES["orders"], n),
        "currency": np.array(["USD", "KRW", "EUR"])[rng.integers(0, 3, n)],
        "amount": rng.integers(100, 90_000, n) / 100.0,
    }
    n = SIZES["shipments"]
    t["shipments"] = {
        "shipment_id": np.arange(1, n + 1),
        "order_id": rng.integers(1, SIZES["orders"], n),
        "status": np.array(["label_created", "in_transit", "delivered"])[rng.integers(0, 3, n)],
    }
    n = SIZES["products"]
    t["products"] = {
        "sku": np.array([f"SKU-{i:05d}" for i in range(n)]),
        "name": np.array([f"Product {i}" for i in range(n)]),
        "price": rng.integers(500, 20_000, n) / 100.0,
    }
    out = {}
    for k, v in t.items():
        # the export stamps its own time; the checks exclude this column on both sides
        n = len(next(iter(v.values())))
        v["loaded_at"] = np.full(n, np.datetime64("2026-11-30T23:00:00"), dtype="datetime64[us]")
        out[k] = pa.table(v)
    return out


def migrated(name, v, legacy, np, pa, pc):
    """What load `v` of the migration wrote for table `name`."""
    t = legacy
    if name == "orders":
        if v == 0:
            t = t.slice(0, t.num_rows - 1204)
        if v <= 1:
            amt = t["amount"].to_numpy().copy()
            amt[np.arange(37) * 9001 % t.num_rows] -= 0.01
            t = t.set_column(t.schema.get_field_index("amount"), "amount", pa.array(np.round(amt, 2)))
    elif name == "customers":
        if v == 0:
            t = t.set_column(1, "email", pc.utf8_lower(t["email"]))
        if v <= 1:
            t = t.set_column(2, "country", pc.replace_substring(t["country"], "UK", "GB"))
    elif name == "payments":
        if v == 0:
            ids = t["payment_id"].to_pylist()
            for i in (17, 18_000, 250_000):
                ids[i] = None
            t = t.set_column(0, "payment_id", pa.array(ids, pa.int64()))
        elif v == 1:
            cur = t["currency"].to_numpy(zero_copy_only=False).copy()
            cur[::190] = np.char.lower(cur[::190].astype(str))
            t = t.set_column(2, "currency", pa.array(cur))
    elif name == "shipments":
        if v <= 1:
            t = t.set_column(2, "status", pc.replace_substring(t["status"], "in_transit", "IN_TRANSIT"))
        if v == 4:
            mask = np.ones(t.num_rows, dtype=bool)
            mask[np.arange(14) * 20_011] = False
            t = t.filter(pa.array(mask))
    # every load stamps its own load time, which the checks exclude
    stamp = np.full(t.num_rows, np.datetime64("2026-12-01T02:00:00") + np.timedelta64(v, "D"), dtype="datetime64[us]")
    return t.set_column(t.schema.get_field_index("loaded_at"), "loaded_at", pa.array(stamp))


def post(path: str, data: dict) -> str:
    body = urllib.parse.urlencode(data).encode()
    req = urllib.request.Request(BASE + path, data=body, method="POST")

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):
            return None

    opener = urllib.request.build_opener(NoRedirect)
    try:
        opener.open(req)
    except urllib.error.HTTPError as e:
        if e.code == 303:
            return e.headers["location"]
        raise
    raise RuntimeError("expected a redirect")


def wait_done(run_id: int) -> str:
    import json

    for _ in range(600):
        with urllib.request.urlopen(f"{BASE}/runs/{run_id}/json") as r:
            run = json.load(r)
        if run["status"] != "running":
            return run["status"]
        time.sleep(0.25)
    raise RuntimeError(f"run {run_id} did not finish")


def wait_server() -> None:
    for _ in range(100):
        try:
            urllib.request.urlopen(BASE + "/runs").read()
            return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError("server did not start")


def screenshots(detail_id: int, dark: bool) -> None:
    from playwright.sync_api import sync_playwright

    chrome = os.environ.get("CHROME", r"C:\Program Files\Google\Chrome\Application\chrome.exe")
    theme = "dark" if dark else "light"
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=chrome)
        ctx = b.new_context(viewport={"width": 1280, "height": 760}, device_scale_factor=1.5,
                            color_scheme=theme, reduced_motion="reduce")
        page = ctx.new_page()
        for name, url, height in (("runs", "/runs", 760), ("grid", "/grid", 560), (f"run", f"/runs/{detail_id}", 980)):
            page.set_viewport_size({"width": 1280, "height": height})
            page.goto(BASE + url)
            page.wait_for_load_state("networkidle")
            path = OUT / f"web-{name}-{theme}.png"
            page.screenshot(path=str(path))
            print(path, path.stat().st_size // 1024, "KB")
        b.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workdir", help="where to put the data and history (default: a temp dir)")
    ap.add_argument("--gap", type=float, default=60.0,
                    help="seconds between nightly batches (default 60: each batch starts on a new wall-clock "
                         "minute, so the grid gets one clean column per batch)")
    args = ap.parse_args()

    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from deltalake import write_deltalake

    work = Path(args.workdir or tempfile.mkdtemp(prefix="lake-sift-web-demo-"))
    if work.exists():
        shutil.rmtree(work)
    (work / "legacy").mkdir(parents=True)
    legacy = legacy_tables(np, pa)
    for name, t in legacy.items():
        pq.write_table(t, work / "legacy" / f"{name}.parquet")
    for v in range(BATCHES):
        for name, t in legacy.items():
            write_deltalake(str(work / "lake" / name), migrated(name, v, t, np, pa, pc), mode="overwrite",
                            schema_mode="overwrite")

    exe = shutil.which("lake-sift") or "lake-sift"
    # Made-up data, so the demo server stores and shows cell values (--show-values); a
    # default server shows keys, column names and counts only.
    server = subprocess.Popen([exe, "web", "--show-values", "--port", str(PORT), "--db", str(work / "history.db")], cwd=work,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_server()
        detail_id = None
        for v in range(BATCHES):
            if args.gap >= 60:
                # start each batch just after a minute boundary so it lands in one grid column
                time.sleep((60 - time.time() % 60) + 1 if v or time.time() % 60 > 40 else 0)
            for name in SIZES:
                loc = post("/runs", {
                    "mode": "diff",
                    "left": f"legacy/{name}.parquet",
                    "right": f"delta:lake/{name}@{v}",
                    "key": KEYS[name],
                    "exclude": "loaded_at",
                })
                run_id = int(loc.rsplit("/", 1)[1])
                status = wait_done(run_id)
                print(f"load {v} {name:10} run #{run_id} {status}")
                if name == "orders" and v == 0:
                    detail_id = run_id
            if v < BATCHES - 1 and args.gap < 60:
                time.sleep(args.gap)
        for dark in (False, True):
            screenshots(detail_id, dark)
    finally:
        server.terminate()
        server.wait(timeout=10)


if __name__ == "__main__":
    sys.exit(main())
