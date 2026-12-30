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

"""`lake-sift batch --results DIR --resume` and `group-by`.

* A table is not compared again only when everything its earlier result rests on is the same: the
  files, versions, options, packages, and the stored file itself. Every change below must lead to a
  new comparison, since a wrong reuse would report a table as equal that no longer is.
* `group-by` counts the same groups for files, both engines and a database, and changes no verdict.
"""

from __future__ import annotations

import datetime as dt
import http.server
import json
import os
import signal
import subprocess
import sys
import threading
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import lakesift._batch_results as stored
import lakesift.batch as batch
from lakesift import DeltaSource, ParquetSource, diff
from lakesift.core import DiffError
from test_batch import (  # noqa: F401 (lake and server are fixtures)
    SLOW, SRC, by_name, lake, linux, run, runner, server, worker, write)


def reused(report):
    return {t["name"]: t["earlier_result_of"] is not None for t in report["tables"]}


def rewrite(path, change):
    record = json.loads(path.read_text(encoding="utf-8"))
    change(record)
    path.write_text(json.dumps(record), encoding="utf-8")


def test_results_and_resume(lake):
    lake.table("same")
    lake.table("other", rv=["SECRETVALUE"] * 10)
    listing = lake.listing("[same]\n[other]\n[missing]\n[a/b: c]\nleft = a/same.parquet\nright = b/other.parquet\n")
    code, first, _ = run(listing, "--results", "out")
    assert code == 2 and not any(reused(first).values())
    files = sorted(p.name for p in (lake.root / "out" / "tables").iterdir())
    assert len(files) == 4 and all(f.endswith(".json") for f in files)
    assert json.loads((lake.root / "out" / "summary.json").read_text(encoding="utf-8")) == first
    assert "4 tables: 1 equal" in (lake.root / "out" / "summary.md").read_text(encoding="utf-8")
    text = "".join(p.read_text(encoding="utf-8") for p in (lake.root / "out").rglob("*.*"))
    assert "SECRETVALUE" not in text

    # Without --resume everything is compared again.
    assert not any(reused(run(listing, "--results", "out")[1]).values())
    code, again, r = run(listing, "--results", "out", "--resume")
    assert code == 2
    assert reused(again) == {"same": True, "other": True, "missing": False, "a/b: c": True}
    assert "3 of 4 results are from an earlier run" in again["notes"][0]
    for t, u in zip(first["tables"], again["tables"]):
        assert {k: t[k] for k in ("status", "rows", "summary", "changed_by_column")} == {
            k: u[k] for k in ("status", "rows", "summary", "changed_by_column")}
    # What was missing is there now.
    lake.table("missing")
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 1 and reused(report)["missing"] is False
    human = runner.invoke(batch.app, [listing, "--results", "out", "--resume"])
    assert human.exit_code == 1 and human.stdout.count("earlier result, compared 20") == 4


def test_resume_when_everything_is_equal_is_0_only_while_it_is(lake):
    lake.table("t")
    listing = lake.listing("[t]\n")
    run(listing, "--results", "out")
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 0 and reused(report) == {"t": True}
    lake.table("t", rv=["v0"] * 10)
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 1 and reused(report) == {"t": False}


@pytest.mark.parametrize("change", ["touch", "same size", "other file", "option", "source", "package"])
def test_what_makes_a_table_compared_again(lake, monkeypatch, change):
    lake.table("t")
    lake.table("u")
    right, body, status = lake.root / "b" / "t.parquet", "[t]\n", "equal"

    def plain(first):  # not compressed, so another letter does not change the size
        pq.write_table(pa.table({"id": range(10), "v": [first] + [f"v{i}" for i in range(1, 10)]}), right,
                       compression="NONE")

    plain("v0")
    run(lake.listing("[t]\n"), "--results", "out")
    if change == "touch":
        os.utime(right, ns=(1, right.stat().st_mtime_ns + 1000))
    elif change == "same size":
        size = right.stat().st_size
        plain("v_")
        assert right.stat().st_size == size
        status = "different"
    elif change == "other file":
        monkeypatch.chdir(lake.root / "tmp")
        for side in "ab":
            write(lake.root / "tmp" / side / "t.parquet", range(10))
        (lake.root / "out").rename(lake.root / "tmp" / "out")
    elif change == "option":
        body = "[t]\nignore-case = yes\n"
    elif change == "source":
        body = "[t]\nright = b/u.parquet\n"
    elif change == "package":
        path = next((lake.root / "out" / "tables").iterdir())

        def older(r):
            r["resume"]["basis"]["packages"]["duckdb"] = "1.0"
            del r["sha256"]
            r["sha256"] = stored._digest(r)
        rewrite(path, older)
    code, report, r = run(lake.listing(body), "--results", "out", "--resume")
    assert reused(report) == {"t": False} and report["tables"][0]["status"] == status, r.stderr


@pytest.mark.parametrize("damage", [
    lambda p: p.write_text("", encoding="utf-8"),
    lambda p: p.write_text(p.read_text(encoding="utf-8")[:-20], encoding="utf-8"),
    lambda p: p.write_text("[]", encoding="utf-8"),
    lambda p: p.write_bytes(b"\xff\xfe"),
    lambda p: rewrite(p, lambda r: r["resume"]["result"]["rows"].update(left=11)),
    lambda p: rewrite(p, lambda r: r.pop("sha256")),
])
def test_a_damaged_result_is_not_used(lake, damage):
    lake.table("t")
    listing = lake.listing("[t]\n")
    run(listing, "--results", "out")
    damage(next((lake.root / "out" / "tables").iterdir()))
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 0 and reused(report) == {"t": False}
    assert reused(run(listing, "--results", "out", "--resume")[1]) == {"t": True}


def test_empty_tables_and_resume(lake):
    lake.table("t", [], [])
    allowed, not_allowed = "[t]\nallow-empty = yes\n", "[t]\n"
    assert run(lake.listing(not_allowed), "--results", "out")[0] == 2
    assert reused(run(lake.listing(not_allowed), "--results", "out", "--resume")[1]) == {"t": False}
    assert run(lake.listing(allowed), "--results", "out")[0] == 0
    code, report, _ = run(lake.listing(allowed), "--results", "out", "--resume")
    assert code == 0 and reused(report) == {"t": True}
    code, report, _ = run(lake.listing(not_allowed), "--results", "out", "--resume")
    assert code == 2 and reused(report) == {"t": False}


@linux
def test_go_on_after_an_interrupt(lake, monkeypatch):
    """What was done is not done again, and what was not is."""
    for n in ("good", "bad1", "bad2", "later"):
        lake.table(n)
    listing = lake.listing("[good]\n[bad1]\n[bad2]\n[later]\n")
    with monkeypatch.context() as m:
        worker(lake, m, "open(os.path.join(job['tmp'], 'started'), 'w').close(); time.sleep(600)")
    code = SLOW.format(src=SRC, worker=str(lake.root / "worker.py"), listing=listing).replace(
        '"--jobs"', '"--results", "out", "--jobs"')
    p = subprocess.Popen([sys.executable, "-c", code], cwd=lake.root, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, start_new_session=True)
    try:
        end = time.monotonic() + 60
        while len(list(lake.temp.glob("*/*/started"))) < 2 and time.monotonic() < end:
            time.sleep(0.05)
        os.killpg(p.pid, signal.SIGINT)
        p.communicate(timeout=30)
    finally:
        p.kill()
    assert p.returncode == 2
    assert json.loads((lake.root / "out" / "summary.json").read_text())["summary"]["not_checked"] == 3
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 0
    assert reused(report) == {"good": True, "bad1": False, "bad2": False, "later": False}


def test_a_process_cannot_claim_an_earlier_result(lake, monkeypatch):
    lake.table("bad")
    worker(lake, monkeypatch, "return {'status': 'same as earlier'}")
    code, report, _ = run(lake.listing("[bad]\n"), "--results", "out", "--resume")
    assert code == 2 and report["tables"][0]["status"] == "not_checked"


def test_input_written_during_the_comparison_is_not_kept(lake, monkeypatch):
    """Only its times changed after the last check: the result stands, but nothing rests on it."""
    lake.table("bad")
    worker(lake, monkeypatch, "from lakesift import cli\nreal = cli._input_notes\n"
           "def late(x):\n    os.utime(job['left'], (5, 5))\n    return real(x)\n"
           "cli._input_notes = late\nreturn plain(job)")
    code, _, _ = run(lake.listing("[bad]\n"), "--results", "out")
    record = json.loads(next((lake.root / "out" / "tables").iterdir()).read_text(encoding="utf-8"))
    assert code == 0 and record["resume"]["basis"] is None
    assert record["resume"]["why_not"] == "an input was written during the comparison"


def test_results_that_cannot_be_written(lake, monkeypatch):
    lake.table("t")
    (lake.root / "file").write_text("x")
    listing = lake.listing("[t]\n")
    assert run(listing, "--results", "file")[0] == 2
    assert run(listing, "--resume")[0] == 2  # needs --results
    monkeypatch.setattr(stored.Results, "save", lambda *a: (_ for _ in ()).throw(OSError(28, "No space left")))
    code, report, _ = run(listing, "--results", "out")
    assert code == 2 and "could not be written" in report["tables"][0]["reason"]


def test_a_source_with_a_secret_is_not_kept(lake, monkeypatch):
    lake.table("t")
    (lake.root / "a" / "u:PASSWORD@x").mkdir()
    listing = lake.listing("[t]\nright = https://u:PASSWORD@localhost:1/t.parquet?sig=SIGNATURE\n")
    assert run(listing, "--results", "out")[0] == 2
    text = "".join(p.read_text(encoding="utf-8") for p in (lake.root / "out").rglob("*.*"))
    assert "PASSWORD" not in text and "SIGNATURE" not in text


def test_delta_version(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    data = pa.table({"id": [1, 2]})
    path = str(tmp_path / "d")
    deltalake.write_deltalake(path, data)
    first = stored.source_version(DeltaSource(path))
    assert first == stored.source_version(DeltaSource(path)) and first["version"] == 0
    deltalake.write_deltalake(path, data, mode="append")
    assert stored.source_version(DeltaSource(path)) != first
    assert stored.source_version(DeltaSource(path, version=0)) == first
    # Another table at the same place starts at version 0 again.
    os.rename(path, path + "_old")
    deltalake.write_deltalake(path, data)
    assert stored.source_version(DeltaSource(path)) != first


def test_iceberg_version(tmp_path):
    sql = pytest.importorskip("pyiceberg.catalog.sql")
    from lakesift import IcebergSource

    cat = sql.SqlCatalog("c", uri=f"sqlite:///{(tmp_path / 'c.db').as_posix()}",
                         warehouse="file://" + (tmp_path / "wh").as_posix())
    cat.create_namespace("ns")
    data = pa.table({"id": pa.array([1, 2], pa.int64())})
    table = cat.create_table("ns.t", schema=data.schema)
    with pytest.raises(stored.NoVersion):  # no snapshot yet
        stored.source_version(IcebergSource(cat.load_table("ns.t")))
    table.append(data)
    first = stored.source_version(IcebergSource(cat.load_table("ns.t")))
    assert first == stored.source_version(IcebergSource(cat.load_table("ns.t")))
    table.append(data)
    assert stored.source_version(IcebergSource(cat.load_table("ns.t"))) != first


def test_remote_files_need_a_strong_etag():
    tags = {"/strong": '"abc"', "/weak": 'W/"abc"', "/none": None}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.send_response(200 if self.path in tags else 404)
            if tags.get(self.path):
                self.send_header("ETag", tags[self.path])
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_port}"
    try:
        assert stored._etag(base + "/strong") == '"abc"'
        for path in ("/weak", "/none", "/gone"):
            with pytest.raises(stored.NoVersion):
                stored._etag(base + path)
        with pytest.raises(stored.NoVersion):
            stored._etag("unknown://bucket/x")
    finally:
        srv.shutdown()


def test_remote_version_uses_etags(monkeypatch):
    files = [["s3://b/x.parquet", 10, "2026-01-01"]]
    monkeypatch.setattr(ParquetSource, "version_stamp", lambda self: {"files": files})
    tag = ['"1"']
    monkeypatch.setattr(stored, "_etag", lambda url: tag[0])
    first = stored.source_version(ParquetSource("s3://b/x.parquet"))
    assert first == stored.source_version(ParquetSource("s3://b/x.parquet"))
    tag[0] = '"2"'  # rewritten within the same second, with the same size
    assert stored.source_version(ParquetSource("s3://b/x.parquet")) != first


# --- group-by -----------------------------------------------------------------------------------

UTC = dt.timezone.utc
D0 = dt.date(2026, 1, 1)


def day(n):
    return D0 + dt.timedelta(days=n)


def grouped(tmp_path, left, right, type_, rtype=None, **options):
    for name, values, t in (("l", left, type_), ("r", right, rtype or type_)):
        pq.write_table(pa.table({"id": pa.array(range(len(values)), pa.int64()), "g": pa.array(values, t)}),
                       tmp_path / f"{name}.parquet")
    with diff(ParquetSource(str(tmp_path / "l.parquet")), ParquetSource(str(tmp_path / "r.parquet")),
              key=["id"], group_by="g", **options) as r:
        return r.groups


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_group_by_day(tmp_path, engine):
    left = [day(0)] * 3 + [day(1)] * 2 + [day(5)] * 4 + [None]
    right = [day(0)] * 3 + [day(1)] + [day(5)] * 4 + [day(7)]
    g = grouped(tmp_path, left, right, pa.date32(), engine=engine)
    assert (g["column"], g["by"], g["groups"], g["differing"]) == ("g", "day", 5, 3)
    assert g["rows"] == [{"value": "2026-01-02", "left": 2, "right": 1},
                         {"value": "2026-01-08", "left": 0, "right": 1}, {"value": None, "left": 1, "right": 0}]
    assert g["empty_days"] == {"count": 4, "ranges": [["2026-01-03", "2026-01-05"], ["2026-01-07", "2026-01-07"]]}


def test_group_by_other_types(tmp_path):
    late = dt.datetime(2026, 1, 1, 23, 59, 59, 999999)
    g = grouped(tmp_path, [late, late], [late, late + dt.timedelta(microseconds=1)], pa.timestamp("us"),
                pa.timestamp("us", tz="UTC"))
    assert g["rows"] == [{"value": "2026-01-01", "left": 2, "right": 1}, {"value": "2026-01-02", "left": 0, "right": 1}]
    g = grouped(tmp_path, [1, 1, 2], [1, 2, 2], pa.int32(), pa.int64())
    assert g["by"] == "value" and g["empty_days"] is None and g["differing"] == 2
    g = grouped(tmp_path, ["a", "A", ""], ["a", "a", None], pa.string())
    assert [r["value"] for r in g["rows"]] == ["", "A", "a", None]
    for t, values in ((pa.float64(), [1.0]), (pa.bool_(), [True])):
        with pytest.raises(DiffError, match="must be a date"):
            grouped(tmp_path, values, values, t)
    with pytest.raises(DiffError, match="not a compared column"):
        grouped(tmp_path, [1], [1], pa.int64(), exclude=["g"])


def test_group_by_too_many(tmp_path, monkeypatch):
    monkeypatch.setattr("lakesift.groups.MAX_GROUPS", 5)
    assert grouped(tmp_path, list(range(5)), list(range(5)), pa.int64())["groups"] == 5
    with pytest.raises(DiffError, match="more than 5"):
        grouped(tmp_path, list(range(6)), list(range(6)), pa.int64())


def test_group_by_in_the_reports(lake):
    for side, days in (("a", [0, 0, 1, 4]), ("b", [0, 1, 1, 4])):
        (lake.root / side).mkdir()
        pq.write_table(pa.table({"id": [1, 2, 3, 4], "d": [day(n) for n in days]}), lake.root / side / "t.parquet")
    listing = lake.listing("group-by = d\n[t]\n")
    r = runner.invoke(batch.app, [listing, "--results", "out"])
    assert r.exit_code == 1
    assert ("d: 2 of 3 days have different row counts: 2026-01-01 (2 / 1), 2026-01-02 (1 / 2)") in r.stdout
    assert "d: no rows on either side on 2 days: 2026-01-03 to 2026-01-04" in r.stdout
    code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 1 and reused(report) == {"t": True} and report["tables"][0]["groups"]["differing"] == 2


def test_group_by_with_options_that_leave_rows_out(tmp_path):
    for side in "lr":
        pq.write_table(pa.table({"id": [1, 1, 2, 3], "n": [1, 2, 1, 1], "gone": [False, False, True, False],
                                 "d": [day(0), day(1), day(2), day(3)]}), tmp_path / f"{side}.parquet")
    with diff(ParquetSource(str(tmp_path / "l.parquet")), ParquetSource(str(tmp_path / "r.parquet")), key=["id"],
              latest_by=["n"], deleted_flag="gone", group_by="d") as r:
        assert r.groups["groups"] == 2 and r.row_counts() == (2, 2)
        assert r.groups["empty_days"]["ranges"] == [["2026-01-03", "2026-01-03"]]


def test_group_by_in_postgres(server, lake, monkeypatch):  # noqa: F811
    """Counted in the database when only some rows are read, and the same as in DuckDB."""
    import psycopg

    from engine_support import pg_env
    from lakesift.sources.postgres import PostgresSource

    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    query = ("SELECT i::bigint AS id, DATE '1969-12-20' + (i % 40)::int AS d, "
             "TIMESTAMP '1969-12-20 23:59:59.999999' + (i % 40) * INTERVAL '7 hours' AS ts, "
             "(i % 7)::int AS n, CASE WHEN i % 9 = 0 THEN NULL ELSE chr(65 + (i % 3)::int) || ' ' END AS s {} ")
    with psycopg.connect(server, autocommit=True) as con:
        con.execute("DROP TABLE IF EXISTS grouped")
        con.execute("CREATE TABLE grouped AS " + query.format("FROM generate_series(0, 49999) i"))
    path = (lake.root / "g.parquet").as_posix()
    duckdb.connect().execute("COPY (" + query.format("FROM range(50000) t(i) WHERE i <> 77") + f") TO '{path}'")
    for column in ("d", "ts", "n", "s"):
        seen = []
        for engine in ("bucket", "sql"):
            with diff(PostgresSource("grouped"), ParquetSource(path), key=["id"], group_by=column,
                      engine=engine) as r:
                assert r.summary()["removed"] == 1 and r.summary()["changed"] == 0
                if engine == "bucket":
                    assert r.engine["rows_compared"] == "differing buckets"
                seen.append(r.groups)
        assert seen[0] == seen[1] and seen[0]["differing"] == 1
        row = seen[0]["rows"][0]
        assert row["left"] == row["right"] + 1


def test_a_database_is_always_compared_again(server, lake, monkeypatch):  # noqa: F811
    import psycopg

    from engine_support import pg_env

    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    with psycopg.connect(server, autocommit=True) as con:
        con.execute("DROP TABLE IF EXISTS again")
        con.execute("CREATE TABLE again AS SELECT i::bigint AS id, 'v' || i AS v FROM generate_series(0, 9) i")
        lake.table("again")
        listing = lake.listing("[again]\n", head="left = postgres:{name}\nright = b/{name}.parquet\nkey = id\n")
        assert run(listing, "--results", "out")[0] == 0
        con.execute("UPDATE again SET v = 'x' WHERE id = 3")
        code, report, _ = run(listing, "--results", "out", "--resume")
    assert code == 1 and by_name(report)["again"]["earlier_result_of"] is None
    record = json.loads(next((lake.root / "out" / "tables").iterdir()).read_text(encoding="utf-8"))
    assert "PostgreSQL names no version" in record["resume"]["why_not"]
