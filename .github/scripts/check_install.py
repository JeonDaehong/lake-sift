"""Checks an installed lake-sift from outside the checkout: `python check_install.py rust|python`.

Compares two files with the command line tool, then reads a file the way it is read against a
database, which is where the Rust core works. "rust": the compiled module must do that and give
the numbers DuckDB gives. "python": there must be no module, and everything else works.
"""

import importlib.metadata
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

import lakesift
from lakesift.engine import DuckDBSide, bucket, rustcore
from lakesift.engine import normalize as n

want = sys.argv[1]
assert want in ("rust", "python")
home = Path(lakesift.__file__).parent
assert home.is_relative_to(Path(sys.prefix)), f"not the installed package: {home}"
assert importlib.metadata.version("lake-sift") == lakesift.__version__

tmp = Path(tempfile.mkdtemp())
con = duckdb.connect()
con.execute("CREATE TABLE a AS SELECT i::BIGINT AS id, i / 8.0::DOUBLE AS v, 'it''s ' || i AS s, "
            "(i / 7.0)::DECIMAL(18,4) AS m, DATE '2020-01-01' + (i % 5000)::INTEGER AS d "
            "FROM range(100000) t(i)")
con.execute("CREATE TABLE b AS SELECT * REPLACE (CASE WHEN id = 77 THEN 'x' ELSE s END AS s) "
            "FROM a WHERE id <> 5")
for t in "ab":
    con.execute(f"COPY {t} TO '{(tmp / t).as_posix()}.parquet' (FORMAT parquet)")


def cli(*args):
    exe = Path(sys.executable).parent / ("lake-sift.exe" if os.name == "nt" else "lake-sift")
    return subprocess.run([str(exe), *map(str, args)], capture_output=True, text=True,
                          encoding="utf-8", cwd=tmp)


for engine in ("auto", "sql", "bucket"):
    p = cli("a.parquet", "b.parquet", "-k", "id", "--engine", engine, "--json")
    assert p.returncode == 1, (engine, p.returncode, p.stdout, p.stderr)
    assert json.loads(p.stdout)["summary"] == {"added": 0, "removed": 1, "changed": 1,
                                               "changed_cells": 1, "schema_changes": 0}, p.stdout
    p = cli("a.parquet", "a.parquet", "-k", "id", "--engine", engine)
    assert p.returncode == 0, (engine, p.returncode, p.stdout, p.stderr)
assert cli("a.parquet", "missing.parquet", "-k", "id").returncode == 2


def scan():
    types = {"v": "DOUBLE", "s": "VARCHAR", "m": "DECIMAL(18,4)", "d": "DATE"}
    plans = [n.plan_column(c, n.family_of(t), n.family_of(t), t, t) for c, t in types.items()]
    key = [n.plan_column("id", n.family_of("BIGINT"), n.family_of("BIGINT"), "BIGINT", "BIGINT", key=True)]
    side = DuckDBSide(con, "a")
    side.begin_pass()
    try:
        return bucket._scan(bucket._SideSQL(side, ["id"], key, plans, left=True, strategy="portable"),
                            64, True)
    finally:
        side.end_pass()


module, why = rustcore.load()
first = scan()
if want == "rust":
    assert module is not None, why
    assert Path(module.__file__).parent == home, module.__file__
    assert first.by == "rust", first
    notices = (home / "THIRD-PARTY-LICENSES.txt").read_text(encoding="utf-8")
    assert "arrow-array" in notices and "Apache License" in notices
    os.environ["LAKESIFT_RUST"] = "0"
    second = scan()
    assert second.by != "rust"
    assert (first.buckets, first.duplicates) == (second.buckets, second.duplicates)
else:
    assert module is None and why == "not part of this installation", (module, why)
    assert first.by != "rust", first
    assert not list(home.glob("_rust*"))
assert sum(b[0] for b in first.buckets.values()) == 100000 and first.duplicates == 0
print(f"lake-sift {lakesift.__version__}, DuckDB {duckdb.__version__}, Python "
      f"{sys.version.split()[0]}, {sys.platform}: files compared, fingerprints by {first.by}")
