#!/usr/bin/env python
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 JeonDaehong
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Everything to ask a real Redshift, in one go and within a time limit.

    python tests/run_redshift_live.py OUT --minutes 50              # REDSHIFT_* of an empty database
    python tests/run_redshift_live.py OUT --minutes 50 --rehearse   # a PostgreSQL acts as Redshift

The service's own questions come first and alone. The random comparisons follow, several at a time:
a warehouse costs the same whether it runs one query or eight. A part that fails does not stop the
others, and a part still running at the limit is ended. OUT gets one log per part, evidence.jsonl
and summary.txt, without the address and without passwords.
"""

from __future__ import annotations

import argparse
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
LIVE, RANDOM = "tests/test_redshift_live.py", "tests/test_warehouse_standin.py"

# name, file, -k expression, seconds at most
FIRST = [("probe", LIVE, "survey or probe", 600)]
REST = [
    ("access", LIVE, "who_may or policies or batch", 2400),
    ("service", LIVE, "not survey and not probe and not who_may and not policies and not batch", 2400),
    ("values", RANDOM, "live and (fingerprint or alone or row_hash)", 2400),
    ("random", RANDOM, "live and diff_follows", 2400),
    ("tables", RANDOM, "live and not (fingerprint or alone or row_hash or diff_follows or explanations or model)", 2400),
    ("options", RANDOM, "live and (explanations or model) and (both or left) and (0 or 1)", 2400),
]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--minutes", type=float, default=50)
    ap.add_argument("--rehearse", action="store_true")
    ap.add_argument("--delay", type=float, default=0, help="with --rehearse: seconds added to every statement")
    a = ap.parse_args()
    out = Path(a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "LAKESIFT_TEST_REDSHIFT": "1", "LAKESIFT_LIVE_EVIDENCE": str(out / "evidence.jsonl"),
           "PYTHONUNBUFFERED": "1", "LAKESIFT_WH_ORACLE_SEEDS": os.environ.get("LAKESIFT_WH_ORACLE_SEEDS", "4"),
           "LAKESIFT_WH_FP_EXAMPLES": os.environ.get("LAKESIFT_WH_FP_EXAMPLES", "2")}
    server = None
    if a.rehearse:
        import pgserver

        server = pgserver.get_server(tempfile.mkdtemp(prefix="lsr-rehearse-"), cleanup_mode="stop")
        pw = "Rehearsal1-not-a-secret"
        env.update(LAKESIFT_STANDIN_PG=server.get_uri(), LAKESIFT_STANDIN_HOST="standin.invalid",
                   LAKESIFT_STANDIN_ADMIN="postgres", LAKESIFT_STANDIN_PASSWORD=pw,
                   REDSHIFT_HOST="standin.invalid", REDSHIFT_DATABASE="postgres", REDSHIFT_USER="postgres",
                   REDSHIFT_PASSWORD=pw, LAKESIFT_STANDIN_DELAY=str(a.delay),
                   LAKESIFT_STANDIN_COUNT=str(out / "statements.txt"),
                   PYTHONPATH=os.pathsep.join([str(HERE / "redshift_standin"), str(HERE), env.get("PYTHONPATH", "")]))
    missing = [k for k in ("HOST", "DATABASE", "USER", "PASSWORD") if not env.get("REDSHIFT_" + k)]
    if missing:
        sys.exit("not set: " + ", ".join("REDSHIFT_" + k for k in missing))
    hide = [env["REDSHIFT_HOST"], env["REDSHIFT_PASSWORD"]]
    began = time.monotonic()
    end = began + a.minutes * 60
    results: dict[str, str] = {}

    def run(parts, extra):
        going = []
        for name, file, which, limit in parts:
            log = open(out / f"{name}.log", "w", encoding="utf-8")
            p = subprocess.Popen([sys.executable, "-m", "pytest", "-v", "-p", "no:cacheprovider", "--tb=short",
                                  "--durations=8", file, "-k", which], stdout=log, stderr=subprocess.STDOUT,
                                 cwd=HERE.parent, env={**env, **extra, "LAKESIFT_LIVE_PART": name})
            going.append((name, p, log, time.monotonic(), min(end, time.monotonic() + limit)))
        while going:
            part = next((g for g in going if g[1].poll() is not None or time.monotonic() > g[4]), None)
            if part is None:
                time.sleep(0.5)
                continue
            going.remove(part)
            name, p, log, start, _ = part
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(20)
                except subprocess.TimeoutExpired:
                    p.kill()
                results[name] = "ended at the time limit"
            else:
                results[name] = f"exit {p.returncode}"
            log.close()
            text = (out / f"{name}.log").read_text(encoding="utf-8", errors="replace")
            for s in hide:
                text = text.replace(s, "<hidden>")
            (out / f"{name}.log").write_text(text, encoding="utf-8")
            n = {w: len(re.findall(rf"^\S+::.* {w}\b", text, re.M)) for w in ("PASSED", "FAILED", "SKIPPED", "ERROR")}
            results[name] += f" after {time.monotonic() - start:.0f} s; " + ", ".join(f"{v} {k.lower()}" for k, v in n.items())

    if not a.rehearse:  # a new endpoint does not answer every connection in its first minutes
        good = 0
        while good < 20 and time.monotonic() < began + 300:
            try:
                socket.create_connection((env["REDSHIFT_HOST"], int(env.get("REDSHIFT_PORT") or 5439)), 3).close()
                good += 1
            except OSError:
                good = 0
            time.sleep(0.5)
        print(f"{time.monotonic() - began:.0f} s until it answered", flush=True)

    try:
        run(FIRST, {})
        # A self-check that fails refuses every comparison. Go on without it, to learn the rest.
        wrong = "exit 0" not in results["probe"]
        run(REST, {"LAKESIFT_LIVE_NO_PROBE": "1"} if wrong else {})
    finally:
        text = "\n".join(f"{k:<8} {v}" for k, v in results.items())
        text += f"\nall      {(time.monotonic() - began) / 60:.1f} minutes\n"
        (out / "summary.txt").write_text(text, encoding="utf-8")
        print(text)
        if server is not None:
            server.cleanup()
    return 0 if len(results) == len(FIRST + REST) and all("exit 0" in v for v in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
