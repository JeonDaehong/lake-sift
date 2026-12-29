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
"""Parquet files are scanned by each query, not loaded into memory first, with every DuckDB
version; and with that, that any path is read as written and that a file replaced at any point
of the comparison is noticed."""

from __future__ import annotations

import http.server
import json
import os
import re
import subprocess
import sys
import threading
from urllib.parse import parse_qs, quote, unquote, urlsplit

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import ParquetSource, diff
from lakesift.cli import app

runner = CliRunner()


def _write(path, sql):
    con = duckdb.connect()
    con.from_query(sql).write_parquet(str(path))
    con.close()
    return str(path)


def _rows(path):
    con = core.connect()
    try:
        return sorted(ParquetSource(path).to_relation(con).fetchall())
    finally:
        con.close()


@pytest.mark.parametrize("columns", [None, ["id"]])
def test_no_row_is_read_before_a_query_asks(tmp_path, columns):
    path = _write(tmp_path / "a.parquet", "SELECT i AS id, i AS v FROM range(10) t(i)")
    con = core.connect()
    rel = ParquetSource(path).to_relation(con, columns=columns)
    plan = rel.explain()
    assert "PARQUET" in plan.upper() and "COLUMN_DATA" not in plan.upper(), plan
    con.close()


# --- paths ------------------------------------------------------------------------------------

NAMES = ["it's.parquet", "''.parquet", "two words.parquet", "\ud55c\uae00 \ud45c.parquet", "semi;colon -- x.parquet",
         "$1.parquet", "%s{}.parquet", "\u00e9\u0301.parquet", "a#b&c=d.parquet"]
if os.name == "posix":
    NAMES += ["back\\slash.parquet", "end\\'.parquet", '"double".parquet', "new\nline.parquet", "\\n.parquet",
              "'); DROP TABLE x; --.parquet"]


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.parametrize("where", ["file", "directory"])
def test_a_name_is_read_as_written(tmp_path, name, where):
    path = tmp_path / name
    if where == "directory":
        path.mkdir()
        _write(tmp_path / "x.parquet", "SELECT 1 AS id, 7 AS v")
        os.replace(tmp_path / "x.parquet", path / "x.parquet")
    else:
        _write(tmp_path / "x.parquet", "SELECT 1 AS id, 7 AS v")
        os.replace(tmp_path / "x.parquet", path)
    try:
        want = duckdb.connect().execute("SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
    except duckdb.Error:  # DuckDB does not list a directory with a backslash in its name
        assert where == "directory" and "\\" in name
        return
    assert _rows(str(path)) == want
    if where == "file":
        assert want == [(1, 7)]
    other = _write(tmp_path / "other.parquet", "SELECT 1 AS id, 8 AS v")
    for engine in ("sql", "bucket"):
        r = runner.invoke(app, [str(path), other, "-k", "id", "--json", "--engine", engine])
        assert r.exit_code == 1, r.output  # "a#b&c=d" as a directory is a partition: a schema change
        j = json.loads(r.stdout)
        assert j["summary"]["changed_cells"] == 1 and j["inputs"]["status"] == "unchanged"


def test_glob_characters_mean_what_they_mean_to_duckdb(tmp_path):
    d = tmp_path / "it's a dir"
    (d / "sub").mkdir(parents=True)
    for i, name in enumerate(("a1", "a2", "b1", "a[1]", "sub/a1")):
        _write(tmp_path / "x.parquet", f"SELECT {i} AS id")
        os.replace(tmp_path / "x.parquet", d / f"{name}.parquet")
    con = duckdb.connect()
    for pattern in ("*.parquet", "a?.parquet", "[ab]1.parquet", "a[1].parquet", "a[[]1].parquet", "**/*.parquet",
                    "*/a1.parquet", "[!a]1.parquet", "a*"):
        path = f"{d}/{pattern}"
        want = sorted(con.execute("SELECT * FROM read_parquet(?)", [path]).fetchall())
        assert want and _rows(path) == want, pattern
    assert _rows(f"{d}/*.parquet") == [(0,), (1,), (2,), (3,)]


def test_a_missing_file_is_an_error(tmp_path):
    path = _write(tmp_path / "a.parquet", "SELECT 1 AS id")
    for missing in ("no such.parquet", "no'such*.parquet"):
        assert runner.invoke(app, [path, str(tmp_path / missing), "-k", "id"]).exit_code == 2


class _S3(http.server.BaseHTTPRequestHandler):
    """Enough of S3 to list a bucket and read objects by range."""

    objects: dict = {}

    def log_message(self, *a):
        pass

    def _reply(self, body: bool):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        if "list-type" in query:
            prefix = query.get("prefix", [""])[0]
            items = "".join(
                f"<Contents><Key>{quote(k) if 'encoding-type' in query else k.replace('&', '&amp;')}</Key>"
                f"<Size>{len(v)}</Size><ETag>&quot;x&quot;</ETag>"
                "<LastModified>2024-01-01T00:00:00.000Z</LastModified></Contents>"
                for k, v in sorted(self.objects.items()) if k.startswith(prefix))
            data = ('<?xml version="1.0"?><ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>'
                    f"{items}</ListBucketResult>").encode()
            self.send_response(200)
        else:
            data = self.objects.get(unquote(url.path).removeprefix("/bucket/"))
            if data is None:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            m = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
            if m:
                lo, hi = int(m[1]), min(int(m[2] or len(data)), len(data) - 1)
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {lo}-{hi}/{len(data)}")
                data = data[lo:hi + 1]
            else:
                self.send_response(200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")
            self.send_header("ETag", '"x"')
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if body:
            self.wfile.write(data)

    def do_GET(self):
        self._reply(True)

    def do_HEAD(self):
        self._reply(False)


def test_s3_paths(tmp_path, monkeypatch):
    try:
        duckdb.connect().execute("INSTALL httpfs; LOAD httpfs")
    except Exception:
        pytest.skip("httpfs extension not available")
    import lakesift.sources.parquet as pq

    objects = {}
    for i, name in enumerate(("plain", "it's \ud55c\uae00 a&b", "day=1/x")):
        objects[f"t/{name}.parquet"] = open(_write(tmp_path / "x.parquet", f"SELECT {i} AS id, {i} AS v"), "rb").read()
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), type("S3", (_S3,), {"objects": objects}))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    real = pq.configure_remote_io

    def to_the_test_server(con, path):
        real(con, path)
        if path.startswith("s3://"):
            con.execute("CREATE OR REPLACE SECRET test (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1', "
                        f"ENDPOINT '127.0.0.1:{srv.server_address[1]}', URL_STYLE 'path', USE_SSL false, "
                        "SCOPE 's3://bucket/')")

    monkeypatch.setattr(pq, "configure_remote_io", to_the_test_server)
    try:
        assert _rows("s3://bucket/t/plain.parquet") == [(0, 0)]
        assert _rows("s3://bucket/t/it's \ud55c\uae00 a&b.parquet") == [(1, 1)]
        assert _rows("s3://bucket/t/*.parquet") == [(0, 0), (1, 1)]
        local = _write(tmp_path / "l.parquet", "SELECT 1 AS id, 2 AS v")
        with diff(ParquetSource("s3://bucket/t/it's \ud55c\uae00 a&b.parquet"), ParquetSource(local), ["id"]) as r:
            assert r.summary()["changed_cells"] == 1 and r.check_inputs()["left"]["read"] == "once"
    finally:
        srv.shutdown()


# --- a file that changes meanwhile ------------------------------------------------------------

STEPS = ["_null_key_count", "_has_duplicate_keys", "_change_stats", "_anti_join", "explain", "report"]


@pytest.mark.parametrize("out", [[], ["--json"], ["--markdown"]])
@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("side", ["l", "r"])
@pytest.mark.parametrize("step", STEPS)
def test_a_file_replaced_at_any_step_is_an_error(tmp_path, monkeypatch, step, side, engine, out):
    """Every query reads the files again, so one that is replaced midway mixes two versions. The
    new version here equals the other side: a mix could look like fewer differences or none."""
    import lakesift.explain as ex

    rows = "SELECT i AS id, 'k' || i AS t, {} AS v FROM range(3000) t(i)"
    lp = _write(tmp_path / "l.parquet", rows.format("i"))
    rp = _write(tmp_path / "r.parquet", rows.format("i + (i % 7 = 0)::INT"))
    new = _write(tmp_path / "new.parquet", rows.format("i" if side == "r" else "i + (i % 7 = 0)::INT"))
    replaced = []

    def before(module, name):
        real = getattr(module, name)

        def wrapped(*a, **k):
            if not replaced:
                os.replace(new, tmp_path / f"{side}.parquet")
                replaced.append(name)
            return real(*a, **k)

        monkeypatch.setattr(module, name, wrapped)

    if step == "explain":
        before(ex, "explain")
    elif step == "report":
        before(core.DiffResult, "check_inputs")
    else:
        before(core, step)
    r = runner.invoke(app, [lp, rp, "-k", "id", "--engine", engine, *out])
    assert replaced and r.exit_code == 2, (r.exit_code, r.output[-500:])


def test_a_file_added_under_a_glob_is_an_error(tmp_path, monkeypatch):
    for d in ("l", "r"):
        (tmp_path / d).mkdir()
        _write(tmp_path / d / "a.parquet", "SELECT i AS id, i AS v FROM range(100) t(i)")
    real = core._change_stats

    def add_first(*a, **k):
        _write(tmp_path / "r" / "b.parquet", "SELECT i + 100 AS id, i AS v FROM range(5) t(i)")
        return real(*a, **k)

    monkeypatch.setattr(core, "_change_stats", add_first)
    r = runner.invoke(app, [f"{tmp_path}/l/*.parquet", f"{tmp_path}/r/*.parquet", "-k", "id"])
    assert r.exit_code == 2 and "changed" in r.output


# --- memory -----------------------------------------------------------------------------------


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("threads", [None, 16])
def test_tables_larger_than_the_memory_limit(tmp_path, engine, threads):
    """About 250 MB of text a side under a limit of 300 MB. With DuckDB 1.5 the files were loaded
    first and, with many cores, did not fit. A thread needs memory of its own, so with 16 the
    comparison starts over with fewer."""
    con = duckdb.connect()
    paths = []
    for name, extra in (("l", ""), ("r", " || CASE WHEN i % 1000 = 0 THEN 'x' ELSE '' END")):
        paths.append(str(tmp_path / f"{name}.parquet"))
        con.execute(f"COPY (SELECT 'key ' || i AS id, repeat(md5(i::VARCHAR), 4){extra} AS v "
                    f"FROM range(1500000) t(i)) TO '{paths[-1]}' (FORMAT parquet)")
    con.close()
    code = "from lakesift.cli import main_entry\nmain_entry()"
    if threads:
        code = ("import lakesift.core as c\nreal = c.connect\n"
                "def many(limit=c.DEFAULT_MEMORY_LIMIT):\n"
                f"    con = real(limit); con.execute('SET GLOBAL threads = {threads}'); return con\n"
                "c.connect = many\n" + code)
    p = subprocess.run([sys.executable, "-c", code, *paths, "-k", "id", "--memory-limit", "300MB",
                        "--engine", engine, "--summary", "--markdown"], capture_output=True, text=True)
    assert p.returncode == 1 and "| 1500 |" in p.stdout, (p.returncode, p.stdout, p.stderr[-800:])


@pytest.fixture
def attempts(monkeypatch):
    """The thread counts `diff` tried. The first `attempts.fail` tries run out of memory."""
    class Tried(list):
        fail, text = 0, "failed to allocate data"

    tried, real = Tried(), core._diff

    def limited(*a, threads=None, **k):
        tried.append(threads)
        if len(tried) <= tried.fail:
            raise duckdb.OutOfMemoryException(tried.text)
        return real(*a, threads=threads, **k)

    monkeypatch.setattr(core, "_diff", limited)
    con = core.connect

    def eight(limit=core.DEFAULT_MEMORY_LIMIT):
        c = con(limit)
        c.execute("SET GLOBAL threads = 8")
        return c

    monkeypatch.setattr(core, "connect", eight)
    return tried


def _pair(tmp_path):
    return [ParquetSource(_write(tmp_path / f"{n}.parquet", f"SELECT 1 AS id, {v} AS v")) for n, v in (("l", 1), ("r", 2))]


def test_fewer_threads_when_memory_runs_out(tmp_path, attempts):
    attempts.fail = 2
    with diff(*_pair(tmp_path), ["id"]) as r:
        assert r.summary()["changed_cells"] == 1
        assert r._resource.execute("SELECT current_setting('threads')").fetchall() == [(2,)]
    assert attempts == [None, 4, 2]


def test_a_delta_table_is_read_again_from_the_start(tmp_path, attempts):
    deltalake = pytest.importorskip("deltalake")
    import pyarrow as pa

    from lakesift import DeltaSource

    for name, v in (("l", [1, 2]), ("r", [1, 3])):
        deltalake.write_deltalake(str(tmp_path / name), pa.table({"id": [1, 2], "v": v}))
    attempts.fail = 1
    with diff(DeltaSource(str(tmp_path / "l")), DeltaSource(str(tmp_path / "r")), ["id"]) as r:
        assert r.summary()["changed_cells"] == 1 and r.check_inputs()["status"] == "unchanged"
    assert attempts == [None, 4]


def test_an_error_when_one_thread_does_not_fit_either(tmp_path, attempts):
    attempts.fail = 99
    with pytest.raises(duckdb.OutOfMemoryException):
        diff(*_pair(tmp_path), ["id"])
    assert attempts == [None, 4, 2, 1]
    left, right = _pair(tmp_path)
    r = runner.invoke(app, [left.path, right.path, "-k", "id", "--memory-limit", "300MB"])
    assert r.exit_code == 2 and "raise --memory-limit (now 300MB)" in " ".join(r.output.split())


def test_a_full_disk_is_not_tried_again(tmp_path, attempts):
    attempts.fail, attempts.text = 99, "failed to offload data block; adjust max_temp_directory_size"
    with pytest.raises(duckdb.OutOfMemoryException):
        diff(*_pair(tmp_path), ["id"])
    assert attempts == [None]


# --- NaN, which many writers leave out of a column's min and max --------------------------------

NAN = float("nan")


def _nan_files(folder, value, *, composite=False, repeat=1):
    """A row group whose key is NaN or -5, with only -5 in its statistics, and 20,000 other keys."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    folder.mkdir()
    rows = [[NAN, -5.0], [value, 1]]
    rows = [r[:1] * (repeat - 1) + r for r in rows]
    for name, (k, v) in {"a": rows, "b": ([float(i) for i in range(20000)] + [19999.0] * (repeat - 1),
                                          [1] * (19999 + repeat))}.items():
        t = pa.table({"g": [0] * len(k), "k": pa.array(k, pa.float64()), "v": v})
        pq.write_table(t if composite else t.drop_columns(["g"]), folder / f"{name}.parquet")
    stats = pq.read_metadata(folder / "a.parquet").row_group(0).column(1 if composite else 0).statistics
    assert (stats.min, stats.max) == (-5.0, -5.0)
    return str(folder / "*.parquet")


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("composite", [False, True])
@pytest.mark.parametrize("repeat", [1, 2])
def test_a_changed_row_with_a_nan_key_is_found(tmp_path, engine, composite, repeat):
    left = _nan_files(tmp_path / "l", 1, composite=composite, repeat=repeat)
    right = _nan_files(tmp_path / "r", 2, composite=composite, repeat=repeat)
    args = ["-k", "g,k" if composite else "k", "--engine", engine, "--json"]
    r = runner.invoke(app, [left, right, *args, *(["--allow-duplicates"] if repeat > 1 else [])])
    assert r.exit_code == 1, r.output
    s = json.loads(r.stdout)["summary"]
    assert (s["changed"], s["added"], s["removed"]) == ((1, 0, 0) if repeat == 1 else (0, repeat, repeat))


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_changed_keys_beside_a_nan_key(tmp_path, engine):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"k": [NAN, 1.0], "v": [1, 1]}), tmp_path / "l.parquet")
    pq.write_table(pa.table({"k": [NAN, 5.0], "v": [2, 1]}), tmp_path / "r.parquet")
    with diff(*(ParquetSource(str(tmp_path / f"{n}.parquet")) for n in "lr"), ["k"], engine=engine) as r:
        s = r.summary()
    assert (s["added"], s["removed"], s["changed"]) == (1, 1, 1)


class _InMemory:
    """The same rows from a DuckDB table, which has no file statistics to go by."""

    def __init__(self, path):
        self.path = path

    def to_relation(self, con, *, columns=None):
        name = f"mem_{abs(hash(self.path))}"
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM read_parquet('{self.path}')")
        rel = con.table(name)
        return rel if columns is None else rel.select(*columns)


@pytest.mark.parametrize("seed", range(int(os.environ.get("LAKESIFT_NAN_SEEDS", "40"))))
def test_float_keys_do_not_depend_on_file_statistics(tmp_path, monkeypatch, seed):
    """Small row groups and many buckets, so that each query wants few of them."""
    import random

    import pyarrow as pa
    import pyarrow.parquet as pq

    monkeypatch.setattr(core, "_BUCKET_ROWS", 2)
    rng = random.Random(seed)
    zero = rng.choice([0.0, -0.0])
    keys = [NAN, zero] + [float(i) for i in rng.sample([*range(-50, 0), *range(1, 50)], rng.randint(6, 40))]
    if rng.random() < 0.5:
        keys.sort(key=lambda k: (k != k, k))
    rows = [(k, rng.choice([0, 1]), rng.choice([1.0, NAN, -0.0])) for k in keys]
    dup = rng.random() < 0.3
    if dup:
        rows += rng.sample(rows, 3)
    other = [(-k if k == 0 else k, g, 9.0 if (k != k or k == 0) and rng.random() < 0.6 else v) for k, g, v in rows]
    if rng.random() < 0.5:
        rng.shuffle(other)
    if rng.random() < 0.2:
        other.pop()
    size, ty = rng.choice([1, 2, 3, 8]), rng.choice([pa.float32(), pa.float64()])
    paths = []
    for name, data in (("l", rows), ("r", other)):
        k, g, v = zip(*data)
        t = pa.table({"k": pa.array(k, ty), "g": pa.array(g, pa.int64()), "v": pa.array(v, pa.float64())})
        paths.append(str(tmp_path / f"{name}.parquet"))
        if rng.random() < 0.7:
            pq.write_table(t, paths[-1], row_group_size=size)
        else:  # with bloom filters
            duckdb.connect().from_arrow(t).query(
                "t", f"COPY t TO '{paths[-1]}' (FORMAT parquet, ROW_GROUP_SIZE {size})")
    for key in (["k"], ["g", "k"]):
        for engine in ("sql", "bucket"):
            got = []
            for source in (ParquetSource, _InMemory):
                with diff(*map(source, paths), key, engine=engine, allow_duplicates=dup) as r:
                    s = r.summary()
                    got.append([s[x] for x in ("added", "removed", "changed", "changed_cells")])
            assert got[0] == got[1], (key, engine)
