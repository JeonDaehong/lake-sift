"""Shared helpers for the reladiff baseline. Connects over the local unix socket as the
`postgres` role (peer/trust auth) — no password is used or stored anywhere."""
from __future__ import annotations

import json
import os
import time

import psycopg2

SOCK = os.environ.get("PGHOST", "/var/run/postgresql")
USER = os.environ.get("PGUSER", "postgres")


def uri(db: str) -> str:
    # reladiff URI; host is a socket dir, so no network and no password
    return f"postgresql://{USER}@/{db}?host={SOCK}"


def conn(db: str):
    c = psycopg2.connect(dbname=db, user=USER, host=SOCK)
    c.autocommit = True
    return c


def q(db: str, sql: str, *params):
    # No `with conn:` — psycopg2 opens a transaction block for it, and VACUUM refuses that.
    c = conn(db)
    try:
        cur = c.cursor()
        cur.execute(sql, params or None)
        try:
            return cur.fetchall()
        except psycopg2.ProgrammingError:
            return None
    finally:
        c.close()


def stats_reset():
    for db in ("bench_a", "bench_b"):
        q(db, "SELECT pg_stat_statements_reset()")


def stats_read():
    """Server-side work since the last reset: calls, rows sent to client, 8KiB blocks
    touched (hit+read), and summed execution time. Same server hosts both DBs."""
    r = q("bench_a", """
        SELECT coalesce(sum(calls),0), coalesce(sum(rows),0),
               coalesce(sum(shared_blks_hit+shared_blks_read),0), coalesce(sum(total_exec_time),0)
        FROM pg_stat_statements
        WHERE query NOT ILIKE '%pg_stat_statements%'""")[0]
    return {"calls": int(r[0]), "rows_to_client": int(r[1]),
            "blocks_touched": int(r[2]), "mb_touched": round(int(r[2]) * 8 / 1024, 1),
            "server_exec_s": round(float(r[3]) / 1000, 2)}


def lo_bytes() -> int:
    """Bytes through the loopback interface (rx); client and server share the host, so the
    delta around a run approximates what crossed the "network" (Linux only)."""
    try:
        with open("/proc/net/dev") as f:
            for line in f:
                if line.strip().startswith("lo:"):
                    return int(line.split(":", 1)[1].split()[0])
    except OSError:
        pass
    return 0


def emit(path: str, rec: dict):
    rec["pgtz"] = os.environ.get("PGTZ")
    rec["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    line = json.dumps(rec, default=str)
    print(line, flush=True)
    with open(path, "a") as f:
        f.write(line + "\n")
