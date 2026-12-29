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

"""Iceberg and Delta read as a stream of batches into DuckDB give the same rows and types as
reading the whole table into Arrow did, on random synthetic table histories: appends, deletes,
overwrites, added, renamed and promoted columns, partitions, and older snapshots or versions.
LAKESIFT_LAKE_SEEDS sets the number of histories. Delete files and deletion vectors written by
other engines are covered by test_lake_streaming_spark.py.
"""

from __future__ import annotations

import datetime as dt
import functools
import http.server
import json
import os
import random
import threading
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from lakesift import ParquetSource, diff
from lakesift.cli import app
from lakesift.sources._exact import exact_table

SEEDS = int(os.environ.get("LAKESIFT_LAKE_SEEDS", "8"))
runner = CliRunner()


try:  # bucket partitions need the optional Rust core
    import pyiceberg_core  # noqa: F401

    _HAS_ICEBERG_CORE = True
except ImportError:
    _HAS_ICEBERG_CORE = False


def _rows(rel) -> tuple[list[str], list, list[str]]:
    cols = rel.columns
    rows = rel.fetchall()
    return [str(t) for t in rel.types], sorted(rows, key=repr), cols


def _random_batch(rng: random.Random, start: int, n: int, cols: dict[str, str]) -> pa.Table:
    data = {"id": pa.array(range(start, start + n), pa.int64())}
    for name, kind in cols.items():
        if kind == "int":
            data[name] = pa.array([rng.choice([None, rng.randint(-5, 5)]) for _ in range(n)], pa.int32())
        elif kind == "float":
            data[name] = pa.array([rng.choice([None, 0.5, -0.0, 1e300, rng.random()]) for _ in range(n)], pa.float32())
        elif kind == "str":
            data[name] = pa.array([rng.choice([None, "", "a", "caf\u00e9", "N"]) for _ in range(n)], pa.string())
        elif kind == "dec":
            data[name] = pa.array([rng.choice([None, Decimal("1.50"), Decimal("-0.01")]) for _ in range(n)],
                                  pa.decimal128(10, 2))
        elif kind == "date":
            data[name] = pa.array([rng.choice([None, dt.date(1500, 1, 1), dt.date(2024, 2, 29)]) for _ in range(n)],
                                  pa.date32())
        elif kind == "part":
            data[name] = pa.array([rng.choice(["x", "y", "z"]) for _ in range(n)], pa.string())
    return pa.table(data)


# --- Delta -------------------------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(SEEDS))
def test_delta_stream_matches_the_whole_table_read(seed, tmp_path):
    pytest.importorskip("deltalake")
    from deltalake import DeltaTable, write_deltalake

    from lakesift import DeltaSource

    rng = random.Random(seed)
    path = str(tmp_path / "t")
    cols = {"p": "part", "a": "int", "f": "float", "s": "str", "d": "dec"}
    part = ["p"] if rng.random() < 0.5 else None
    write_deltalake(path, _random_batch(rng, 0, rng.randint(0, 40), cols), partition_by=part)
    nxt = 1000
    for _ in range(rng.randint(1, 6)):
        op = rng.choice(["append", "delete", "overwrite", "add_column"])
        t = DeltaTable(path)
        if op == "append":
            write_deltalake(path, _random_batch(rng, nxt, rng.randint(1, 30), cols), mode="append")
        elif op == "delete":
            t.delete(f"id % {rng.randint(2, 5)} = 0")
        elif op == "overwrite":
            write_deltalake(path, _random_batch(rng, nxt, rng.randint(1, 30), cols), mode="overwrite",
                            partition_by=part)
        elif op == "add_column":
            cols[f"x{nxt}"] = rng.choice(["int", "str", "date"])
            write_deltalake(path, _random_batch(rng, nxt, rng.randint(1, 10), cols), mode="append",
                            schema_mode="merge")
        nxt += 1000
    latest = DeltaTable(path).version()
    con = duckdb.connect()
    for version in sorted({latest, rng.randint(0, latest)}):
        src = DeltaSource(path, version=version)
        columns = None if rng.random() < 0.7 else ["id", "s"]
        new = _rows(src.to_relation(con, columns=columns))
        old_arrow = DeltaTable(path, version=version).to_pyarrow_table(columns=columns)
        old = _rows(con.from_arrow(exact_table(old_arrow)))
        assert new == old, (seed, version)


def test_delta_version_is_fixed_at_the_first_load(tmp_path):
    """A commit made during the comparison is not seen: schema and rows come from the version
    loaded first."""
    pytest.importorskip("deltalake")
    from deltalake import write_deltalake

    from lakesift import DeltaSource

    path = str(tmp_path / "t")
    write_deltalake(path, pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}))
    src = DeltaSource(path)
    schema = src.arrow_schema()
    write_deltalake(path, pa.table({"id": pa.array([3], pa.int64()), "v": ["c"],
                                    "w": pa.array([1], pa.int64())}), mode="append", schema_mode="merge")
    rel = src.to_relation(duckdb.connect())
    assert sorted(rel.fetchall()) == [(1, "a"), (2, "b")]
    assert schema.names == rel.columns
    assert src.version_stamp()["version"] == 0


def test_delta_column_mapping_goes_through_the_query_engine(tmp_path, monkeypatch):
    """Column mapping turned on by the table property alone (reader version 2, no feature
    list) is still read through delta-rs's engine, which maps physical names to column names."""
    pytest.importorskip("deltalake")
    from deltalake import QueryBuilder, write_deltalake  # noqa: F401

    from lakesift import DeltaSource

    path = str(tmp_path / "t")
    write_deltalake(path, pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", None]}),
                    configuration={"delta.columnMapping.mode": "name"})
    src = DeltaSource(path)
    assert src._needs_engine(src._load()) == ["columnMapping"]
    used = []
    real = DeltaSource._engine_reader
    monkeypatch.setattr(DeltaSource, "_engine_reader",
                        lambda self, *a: used.append(a[-1]) or real(self, *a))
    rel = src.to_relation(duckdb.connect())
    assert used == [["columnMapping"]]
    assert rel.columns == ["id", "v"]
    assert sorted(rel.fetchall(), key=repr) == [(1, "a"), (2, None)]
    assert [str(t) for t in rel.types] == ["BIGINT", "VARCHAR"]


def test_delta_engine_failure_is_an_error(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    import deltalake
    from deltalake import write_deltalake

    from lakesift import DeltaSource
    from lakesift.core import DiffError

    path = str(tmp_path / "t")
    write_deltalake(path, pa.table({"id": pa.array([1], pa.int64())}),
                    configuration={"delta.columnMapping.mode": "name"})

    class Refuses:
        def register(self, *a):
            return self

        def execute(self, sql):
            raise RuntimeError("Unsupported table features required: [typeWidening]")

    monkeypatch.setattr(deltalake, "QueryBuilder", Refuses)
    with pytest.raises(DiffError, match="cannot read this Delta table exactly"):
        DeltaSource(path).to_relation(duckdb.connect())


# --- Iceberg -----------------------------------------------------------------------------------


def _catalog(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog

    (tmp_path / "wh").mkdir(exist_ok=True)
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'cat.db'}",
                     warehouse="file://" + str(tmp_path / "wh").replace("\\", "/"))
    cat.create_namespace("ns")
    return cat


@pytest.mark.parametrize("seed", range(SEEDS))
def test_iceberg_stream_matches_the_whole_table_read(seed, tmp_path):
    pytest.importorskip("pyiceberg")
    from pyiceberg.expressions import EqualTo, GreaterThan
    from pyiceberg.transforms import BucketTransform
    from pyiceberg.types import DoubleType, LongType, StringType

    from lakesift import IcebergSource

    rng = random.Random(seed)
    cat = _catalog(tmp_path)
    cols = {"p": "part", "a": "int", "f": "float", "s": "str", "d": "dec"}
    first = _random_batch(rng, 0, rng.randint(1, 40), cols)
    tbl = cat.create_table("ns.t", schema=first.schema)
    if rng.random() < 0.6:
        with tbl.update_spec() as us:
            if rng.random() < 0.5 or not _HAS_ICEBERG_CORE:
                us.add_identity("p")
            else:
                us.add_field("id", BucketTransform(4), "id_bucket")
    tbl.append(first)
    nxt = 1000
    for _ in range(rng.randint(1, 6)):
        tbl = cat.load_table("ns.t")
        op = rng.choice(["append", "delete", "rename", "add", "promote", "overwrite"])
        arrow_schema = tbl.schema().as_arrow()
        if op == "append":
            batch = _random_batch(rng, nxt, rng.randint(1, 30), cols)
            tbl.append(batch.rename_columns(arrow_schema.names).cast(arrow_schema))
        elif op == "delete":
            tbl.delete(rng.choice([GreaterThan("id", rng.randint(0, 1200)), EqualTo("id", rng.randint(0, 40))]))
        elif op == "overwrite":
            batch = _random_batch(rng, nxt, rng.randint(1, 20), cols)
            tbl.overwrite(batch.rename_columns(arrow_schema.names).cast(arrow_schema))
        elif op == "rename":
            name = rng.choice([c for c in tbl.schema().column_names if c not in ("id",)])
            with tbl.update_schema() as u:
                u.rename_column(name, f"{name}_r")
            cols = {(f"{k}_r" if k == name else k): v for k, v in cols.items()}
        elif op == "add":
            with tbl.update_schema() as u:
                u.add_column(f"x{nxt}", StringType())
            cols[f"x{nxt}"] = "str"
        elif op == "promote":
            fields = {f.name: f for f in tbl.schema().fields}
            with tbl.update_schema() as u:
                for name, f in fields.items():
                    if str(f.field_type) == "int":
                        u.update_column(name, LongType())
                    elif str(f.field_type) == "float":
                        u.update_column(name, DoubleType())
            cols = {k: v for k, v in cols.items()}
        nxt += 1000
    tbl = cat.load_table("ns.t")
    snaps = [s.snapshot_id for s in tbl.snapshots()]
    con = duckdb.connect()
    for snap in sorted({None, rng.choice(snaps)}, key=lambda s: (s is not None, s or 0)):
        src = IcebergSource(tbl, snapshot_id=snap)
        new = _rows(src.to_relation(con))
        old = _rows(con.from_arrow(exact_table(src._scan(("*",)).to_arrow())))
        assert new == old, (seed, snap)


def test_iceberg_equality_deletes_are_an_error(tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg")
    from pyiceberg.table import DataScan

    from lakesift import IcebergSource
    from lakesift.core import DiffError

    cat = _catalog(tmp_path)
    tbl = cat.create_table("ns.t", schema=pa.schema([("id", pa.int64())]))
    tbl.append(pa.table({"id": pa.array([1], pa.int64())}))

    # what PyIceberg raises while planning a scan that meets an equality delete file
    for exc in (ValueError("PyIceberg does not yet support equality deletes: https://..."),
                NotImplementedError("PyIceberg does not yet support equality deletes: x.parquet")):
        def refuse(self, *a, exc=exc, **k):
            raise exc

        monkeypatch.setattr(DataScan, "plan_files", refuse)
        with pytest.raises(DiffError, match="equality delete"):
            IcebergSource(tbl).to_relation(duckdb.connect())


# --- inputs that change during the comparison --------------------------------------------------


def _parquet(path, rows):
    pq.write_table(pa.table(rows), path)
    return str(path)


def test_the_json_says_when_an_input_changed(tmp_path, monkeypatch):
    """--json ends with the input check, taken after every row was written: a reader of the
    JSON alone sees "changed", and the exit code is 2."""
    a = _parquet(tmp_path / "a.parquet", {"id": [1, 2], "v": [1, 2]})
    b = _parquet(tmp_path / "b.parquet", {"id": [1, 2], "v": [1, 3]})
    import lakesift.result as result

    real = result.DiffResult.check_inputs

    def rewrite_first(self):
        _parquet(tmp_path / "b.parquet", {"id": [1, 2, 3], "v": [1, 3, 4]})
        return real(self)

    monkeypatch.setattr(result.DiffResult, "check_inputs", rewrite_first)
    r = runner.invoke(app, [a, b, "-k", "id", "--json"])
    assert r.exit_code == 2
    j = json.loads(r.stdout)
    assert j["inputs"]["status"] == "changed"
    assert j["inputs"]["right"]["unchanged"] is False and j["inputs"]["left"]["unchanged"] is True


def test_diff_checks_inputs_too(tmp_path):
    a = _parquet(tmp_path / "a.parquet", {"id": [1], "v": [1]})
    with diff(ParquetSource(a), ParquetSource(a), key=["id"]) as r:
        assert r.check_inputs()["status"] == "unchanged"
        _parquet(tmp_path / "a.parquet", {"id": [1, 2], "v": [1, 2]})
        assert r.check_inputs()["status"] == "changed"


def test_a_source_without_a_version_is_reported_unchecked(tmp_path):
    a = _parquet(tmp_path / "a.parquet", {"id": [1], "v": [1]})

    class Plain:
        def to_relation(self, con, *, columns=None):
            return ParquetSource(a).to_relation(con, columns=columns)

    with diff(Plain(), ParquetSource(a), key=["id"]) as r:
        got = r.check_inputs()
    assert got["status"] == "unchecked" and got["left"]["unchanged"] is None
    assert got["left"]["why"]


@pytest.mark.parametrize("where", ["dir", "glob", "url"])
def test_every_local_file_read_is_checked(tmp_path, where):
    """The files checked are the files DuckDB reads: those in a directory, a name that starts
    with a dot under a glob, a file:// path. Rewriting one must not pass as unchanged."""
    d = tmp_path / "in"
    d.mkdir()
    _parquet(d / "a.parquet", {"id": [1], "v": [1]})
    _parquet(d / ".b.parquet", {"id": [2], "v": [2]})
    path = {"dir": str(d), "glob": str(d / "*.parquet"),
            "url": ("file://" if d.as_posix().startswith("/") else "file:///")
            + d.as_posix() + "/.b.parquet"}[where]
    try:
        duckdb.connect().execute("SELECT * FROM read_parquet(?)", [path]).fetchall()
    except Exception:
        pytest.skip("this DuckDB does not read such a path")
    with diff(ParquetSource(path), ParquetSource(path), key=["id"]) as r:
        assert r.check_inputs()["status"] == "unchanged"
        _parquet(d / ".b.parquet", {"id": [2, 3], "v": [2, 3]})
        assert r.check_inputs()["status"] == "changed"
        (d / ".b.parquet").unlink()
        assert r.check_inputs()["status"] == "changed"


@pytest.mark.parametrize("kind", ["delta", "iceberg"])
def test_a_lake_table_is_checked_by_its_version(tmp_path, kind):
    """The version read is fixed at the first load, so a commit made meanwhile is not seen and
    the input counts as checked, not as "unchecked"."""
    rows = pa.table({"id": pa.array([1, 2], pa.int64()), "v": pa.array([1, 2], pa.int64())})
    if kind == "delta":
        deltalake = pytest.importorskip("deltalake")
        path = str(tmp_path / "t")
        deltalake.write_deltalake(path, rows)
        from lakesift import DeltaSource

        src = DeltaSource(path)

        def commit():
            deltalake.write_deltalake(path, rows, mode="append")
    else:
        pytest.importorskip("pyiceberg")
        from lakesift import IcebergSource

        cat = _catalog(tmp_path)
        cat.create_table("ns.t", schema=rows.schema).append(rows)
        src = IcebergSource(cat.load_table("ns.t"))

        def commit():
            cat.load_table("ns.t").append(rows)
    with diff(src, src, key=["id"]) as r:
        commit()
        got = r.check_inputs()
        assert got["status"] == "unchanged" and got["left"]["checked_by"], got
        assert r.summary()["added"] == 0


def test_a_lake_table_prints_no_unchecked_note(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = str(tmp_path / "t")
    deltalake.write_deltalake(path, pa.table({"id": pa.array([1], pa.int64())}))
    r = runner.invoke(app, [f"delta:{path}", f"delta:{path}", "-k", "id"])
    assert r.exit_code == 0 and "not checked" not in r.output


def test_a_failed_second_check_is_unchecked_not_changed(tmp_path, monkeypatch):
    a = _parquet(tmp_path / "a.parquet", {"id": [1], "v": [1]})
    with diff(ParquetSource(a), ParquetSource(a), key=["id"]) as r:
        monkeypatch.setattr(ParquetSource, "version_stamp", lambda self: 1 / 0)
        got = r.check_inputs()
    assert got["status"] == "unchecked" and "after the comparison" in got["left"]["why"]


@pytest.mark.parametrize("where", ["dir", "glob"])
def test_ns_timestamps_with_a_zone_are_read_from_every_file(tmp_path, where):
    """These columns are read through pyarrow, not DuckDB. A file whose name starts with a dot
    was left out under a glob, and its rows were missing from the comparison."""
    d = tmp_path / "in"
    d.mkdir()
    for i, name in enumerate(("a.parquet", ".b.parquet")):
        _parquet(d / name, {"id": [i], "t": pa.array([1001 + i], pa.timestamp("ns", tz="UTC"))})
    path = str(d) if where == "dir" else str(d / "*.parquet")
    con = duckdb.connect()
    try:
        want = con.execute("SELECT count(*) FROM read_parquet(?)", [path]).fetchall()
    except Exception:
        pytest.skip("this DuckDB does not read such a path")
    assert want == [(2,)] and len(ParquetSource(path).to_relation(con).fetchall()) == 2


class _Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a):
        pass


@pytest.fixture
def served(tmp_path):
    handler = functools.partial(_Quiet, directory=str(tmp_path))
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()


def test_remote_parquet_is_read_once_and_checked(tmp_path, served):
    """A remote file is read once into DuckDB: replacing it after the read changes nothing in
    the result, and the input check (size and last-modified time) reports the change."""
    try:
        duckdb.connect().execute("INSTALL httpfs; LOAD httpfs")
    except Exception:
        pytest.skip("httpfs extension not available")
    _parquet(tmp_path / "a.parquet", {"id": [1, 2], "v": [1, 2]})
    _parquet(tmp_path / "b.parquet", {"id": [1, 2], "v": [1, 3]})
    with diff(ParquetSource(f"{served}/a.parquet"), ParquetSource(f"{served}/b.parquet"),
              key=["id"]) as r:
        before = r.check_inputs()
        assert before["status"] == "unchanged", before
        assert before["right"]["read"] == "once"
        _parquet(tmp_path / "b.parquet", {"id": [1, 2, 3], "v": [1, 3, 4]})
        assert r.summary()["added"] == 0  # the rows read before the change
        assert [c.key for c in r.changed_cells] == [{"id": 2}]
        assert r.check_inputs()["status"] == "changed"


def test_the_schema_of_a_remote_parquet_file_does_not_load_its_rows(tmp_path, served, monkeypatch):
    """The schema needs the footer alone: a schema check copies no rows, and a comparison of
    some columns copies each side once, with only those columns."""
    try:
        duckdb.connect().execute("INSTALL httpfs; LOAD httpfs")
    except Exception:
        pytest.skip("httpfs extension not available")
    import lakesift.sources._stream as stream
    from lakesift.core import schema_diff

    _parquet(tmp_path / "a.parquet", {"id": [1, 2], "v": [1, 2], "w": ["x", "y"]})
    _parquet(tmp_path / "b.parquet", {"id": [1, 2], "v": [1, 3], "w": ["x", "z"]})
    left, right = (ParquetSource(f"{served}/{n}.parquet") for n in "ab")
    copies = []
    real = stream.new_table_name
    monkeypatch.setattr(stream, "new_table_name", lambda: copies.append(real()) or copies[-1])
    schema_diff(left, right).close()
    assert copies == []
    with diff(left, right, key=["id"], columns=["v"]) as r:
        assert [(c.key, c.column) for c in r.changed_cells] == [({"id": 2}, "v")]
        for name in copies:
            assert r._resource.table(name).columns == ["id", "v"]
    assert len(copies) == 2


@pytest.mark.parametrize("args", [[], ["--json"], ["--markdown"], ["--engine", "bucket"]])
@pytest.mark.parametrize("fails", ["before", "after"])
def test_an_unchecked_input_read_more_than_once_is_exit_2(tmp_path, monkeypatch, args, fails):
    """Every query reads a local file again. If its files cannot be listed or timed, a change
    would go unnoticed, so equal-looking inputs are not reported as equal."""
    a = _parquet(tmp_path / "a.parquet", {"id": [1], "v": [1]})
    if fails == "before":
        monkeypatch.setattr(ParquetSource, "_local_files", lambda self: [])
    else:  # a check that breaks, not a file that is gone (that is "changed")
        stamp, calls = ParquetSource.version_stamp, []

        def broken(self):
            calls.append(1)
            if len(calls) > 2:  # one per side before the comparison
                raise RuntimeError("x")
            return stamp(self)

        monkeypatch.setattr(ParquetSource, "version_stamp", broken)
    r = runner.invoke(app, [a, a, "-k", "id", *args])
    assert r.exit_code == 2, r.output
    assert "read more than once" in " ".join(r.output.split())
    if args == ["--json"]:
        assert json.loads(r.stdout)["inputs"]["status"] == "unchecked"


def test_an_unchecked_input_read_once_is_only_named(tmp_path, monkeypatch):
    a = _parquet(tmp_path / "a.parquet", {"id": [1], "v": [1]})
    monkeypatch.setattr(ParquetSource, "version_stamp", lambda self: {
        "kind": "parquet", "read": "once", "checked_by": None, "why": "no time"})
    r = runner.invoke(app, [a, a, "-k", "id"])
    assert r.exit_code == 0 and "was not checked" in " ".join(r.output.split())


def test_other_remote_schemes_are_read_once():
    from lakesift.sources.parquet import _is_local

    assert _is_local("a/b.parquet") and _is_local("C:/a.parquet") and _is_local("file:///a.parquet")
    for p in ("s3://b/a.parquet", "az://c/a.parquet", "abfss://c/a.parquet", "hf://d/a.parquet"):
        assert not _is_local(p)
