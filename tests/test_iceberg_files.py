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

"""Iceberg data files read by DuckDB itself give what PyIceberg's read gives, and every table
that needs more than the files' own columns is read through PyIceberg.
LAKESIFT_LAKE_SEEDS sets the number of random tables."""

from __future__ import annotations

import datetime as dt
import io
import json
import os
import random
import uuid
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

pytest.importorskip("pyiceberg")

from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402
from pyiceberg.table import DataScan  # noqa: E402

from lakesift import IcebergSource, diff  # noqa: E402
from lakesift.cli import app  # noqa: E402
from lakesift.core import DiffError  # noqa: E402
from lakesift.sources import _iceberg_files  # noqa: E402
from lakesift.sources._exact import exact_table  # noqa: E402

SEEDS = int(os.environ.get("LAKESIFT_LAKE_SEEDS", "8"))
runner = CliRunner()
UTC = dt.timezone.utc


@pytest.fixture
def cat(tmp_path):
    return _catalog(tmp_path / "wh")


def _catalog(warehouse, name="t"):
    warehouse.mkdir(parents=True, exist_ok=True)
    c = SqlCatalog(name, uri=f"sqlite:///{warehouse.parent / 'cat.db'}",
                   warehouse="file://" + str(warehouse).replace("\\", "/"))
    c.create_namespace_if_not_exists("ns")
    return c


def _table(cat, data, name="a", **kw):
    t = cat.create_table(f"ns.{name}", schema=data.schema, **kw)
    t.append(data)
    return cat.load_table(f"ns.{name}")


def _rows(rel):
    return rel.columns, [str(t) for t in rel.types], sorted(map(repr, rel.fetchall()))


def _check(tbl, reader, reason=None, **kw):
    """Both reads give the same columns, types and rows, and the expected one was used."""
    src = IcebergSource(tbl, **kw)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    got = _rows(src.to_relation(con))
    assert got == _rows(con.from_arrow(exact_table(src._scan(("*",)).to_arrow())))
    assert src.read_info["reader"] == reader, src.read_info
    if reason:
        assert reason in src.read_info["reason"]
    assert src.version_stamp()["read"] == ("per query" if reader == "duckdb" else "once")
    return got


def _set(data_file, old, new):
    """Change one value of a planned data file, which PyIceberg gives read-only."""
    i, = [i for i, v in enumerate(data_file._data) if type(v) is type(old) and v == old]
    data_file._data[i] = new


def _files(tbl):
    return [_iceberg_files._local_path(t.file.file_path) for t in tbl.scan().plan_files()]


SIMPLE = pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", None, ""],
                   "n": pa.array([1, None, 3], pa.int32())})

PLAIN = {
    "b": pa.array([True, False, None]),
    "i": pa.array([-2**31, 2**31 - 1, None], pa.int32()),
    "l": pa.array([-2**63, 2**63 - 1, None], pa.int64()),
    "f": pa.array([-0.0, float("nan"), 3.4e38], pa.float32()),
    "d": pa.array([float("-inf"), 5e-324, 0.1], pa.float64()),
    "d9": pa.array([Decimal("1.23"), Decimal("-9999999.99"), None], pa.decimal128(9, 2)),
    "d18": pa.array([Decimal("0.000001"), None, Decimal("-999999999999.999999")], pa.decimal128(18, 6)),
    "d38": pa.array([Decimal("9" * 38), Decimal("-" + "9" * 38), None], pa.decimal128(38, 0)),
    "day": pa.array([dt.date(1, 1, 1), dt.date(9999, 12, 31), dt.date(1582, 10, 10)]),
    "ts": pa.array([dt.datetime(1500, 1, 1, 0, 0, 0, 1), dt.datetime(9999, 12, 31, 23, 59, 59, 999999),
                    None], pa.timestamp("us")),
    "tz": pa.array([dt.datetime(1969, 12, 31, 23, 59, 59, 999999, UTC), None,
                    dt.datetime(2024, 3, 31, 1, 30, tzinfo=UTC)], pa.timestamp("us", tz="UTC")),
    "s": pa.array(["", "한글 e\u0301", "a\x00b'\"\n"]),
    "bin": pa.array([b"", b"\x00\xff", None], pa.binary()),
}


def test_plain_types_are_read_by_duckdb(cat):
    data = pa.table({"id": pa.array([1, 2, 3], pa.int64()), **PLAIN})
    tbl = _table(cat, data)
    tbl.append(data)
    _, types, _ = _check(cat.load_table("ns.a"), "duckdb")
    assert "TIMESTAMP WITH TIME ZONE" in types and "DECIMAL(38,0)" in types and "BLOB" in types


@pytest.mark.parametrize("name,values", [
    ("time", pa.array([dt.time(1, 2, 3, 4)], pa.time64("us"))),
    pytest.param("uuid", pa.array([uuid.UUID(int=7).bytes], pa.uuid()) if hasattr(pa, "uuid") else None,
                 marks=pytest.mark.skipif(not hasattr(pa, "uuid"), reason="needs pyarrow 18")),
    ("fixed", pa.array([b"abcd"], pa.binary(4))),
    ("list", pa.array([[1, None]], pa.list_(pa.int64()))),
    ("struct", pa.array([{"x": 1}], pa.struct([("x", pa.int64())]))),
    ("map", pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64()))),
])
def test_other_types_go_through_pyiceberg(cat, name, values):
    tbl = _table(cat, pa.table({"id": pa.array([1], pa.int64()), "x": values}))
    _check(tbl, "pyiceberg", "columns of type " + name)


def test_nothing_is_copied_and_only_the_wanted_columns_are_read(cat):
    src = IcebergSource(_table(cat, SIMPLE))
    con = duckdb.connect()
    rel = src.to_relation(con, columns=["n", "id"])
    assert con.execute("SELECT count(*) FROM duckdb_tables()").fetchall() == [(0,)]
    want = src._scan(("n", "id")).to_arrow()
    assert rel.columns == want.column_names
    assert "PARQUET" in rel.explain().upper() and "COLUMN_DATA" not in rel.explain().upper()


@pytest.mark.parametrize("folder", ["it's a \"t\"", "한글 폴더", "a%20b+c", "p=1", "semi;--x"])
def test_odd_paths(tmp_path, folder):
    c = _catalog(tmp_path / folder)
    got = _check(_table(c, SIMPLE), "duckdb")
    assert got[0] == ["id", "v", "n"]  # p=1 gives no column p


@pytest.mark.parametrize("folder", ["a*b", "a[b]"])
def test_pattern_characters_in_a_path(tmp_path, folder):
    _check(_table(_catalog(tmp_path / folder), SIMPLE), "pyiceberg", "pattern")


def test_partitioned_table(cat):
    tbl = cat.create_table("ns.p", schema=SIMPLE.schema)
    with tbl.update_spec() as u:
        u.add_identity("n")
    tbl.append(SIMPLE)
    tbl = cat.load_table("ns.p")
    assert len(_files(tbl)) == 3
    _check(tbl, "duckdb")


# --- schema evolution ---------------------------------------------------------------------------


def _evolve(what):
    from pyiceberg.types import LongType, StringType

    def change(u):
        if what == "rename":
            u.rename_column("v", "w")
        elif what == "swap names":
            u.rename_column("v", "tmp")
        elif what == "add":
            u.add_column("new", StringType())
        elif what == "drop":
            u.delete_column("v")
        elif what == "reorder":
            u.move_first("n")
        elif what == "widen":
            u.update_column("n", LongType())
    return change


@pytest.mark.parametrize("what", ["rename", "add", "drop", "reorder", "widen"])
@pytest.mark.parametrize("append_after", [False, True])
def test_a_changed_schema_goes_through_pyiceberg(cat, what, append_after):
    tbl = _table(cat, SIMPLE)
    first = tbl.current_snapshot().snapshot_id
    with tbl.update_schema() as u:
        _evolve(what)(u)
    tbl = cat.load_table("ns.a")
    if append_after:  # one file in the old schema, one in the new
        s = tbl.schema().as_arrow()
        tbl.append(pa.table({f.name: pa.nulls(1, f.type) for f in s}, schema=s))
        tbl = cat.load_table("ns.a")
    _check(tbl, "pyiceberg", "not the table's current columns")
    _check(tbl, "duckdb", snapshot_id=first)  # that snapshot's own schema


def test_a_column_dropped_and_added_again_under_its_name(cat):
    """Same name, same type, another field id: the old file's values are not this column's."""
    from pyiceberg.types import StringType

    tbl = _table(cat, SIMPLE.select(["id", "v"]))
    with tbl.update_schema() as u:
        u.delete_column("v")
    with tbl.update_schema() as u:
        u.add_column("v", StringType())
    _, _, rows = _check(cat.load_table("ns.a"), "pyiceberg", "not the table's current columns")
    assert rows == ["(1, None)", "(2, None)", "(3, None)"]


def test_two_names_exchanged(cat):
    data = pa.table({"id": pa.array([1], pa.int64()), "x": ["left"], "y": ["right"]})
    tbl = _table(cat, data)
    for a, b in (("x", "t"), ("y", "x"), ("t", "y")):
        with tbl.update_schema() as u:
            u.rename_column(a, b)
    _check(cat.load_table("ns.a"), "pyiceberg", "not the table's current columns")


def test_initial_default(cat):
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField, StringType

    tbl = _table(cat, SIMPLE)
    with tbl.update_schema() as u:
        u.add_column("c", StringType())
    tbl = cat.load_table("ns.a")
    # PyIceberg reads initial defaults but does not write the format version that has them
    now = tbl.schema()
    fields = [*now.fields[:-1], NestedField(now.fields[-1].field_id, "c", StringType(), required=False,
                                            initial_default="dflt")]
    schemas = tbl.metadata.schemas
    schemas[[x.schema_id for x in schemas].index(now.schema_id)] = Schema(*fields, schema_id=now.schema_id)
    _, _, rows = _check(tbl, "pyiceberg", "not the table's current columns")
    assert all("'dflt'" in r for r in rows)


def test_files_without_field_ids_are_matched_by_name_mapping(cat, tmp_path):
    tbl = cat.create_table("ns.a", schema=SIMPLE.schema)
    path = tmp_path / "plain.parquet"
    pq.write_table(SIMPLE, path)
    tbl.add_files(["file://" + path.as_posix()])
    _check(cat.load_table("ns.a"), "pyiceberg", "not the table's current columns")


def test_partition_value_that_is_not_in_the_file(cat, monkeypatch):
    tbl = cat.create_table("ns.a", schema=SIMPLE.schema)
    with tbl.update_spec() as u:
        u.add_identity("n")
    tbl.append(SIMPLE.slice(0, 1))
    tbl = cat.load_table("ns.a")
    path, = _files(tbl)
    pq.write_table(pq.read_table(path).drop_columns(["n"]), path)  # keeps the field ids
    # PyIceberg knows the file's size from the manifest; read it as it is now
    real = DataScan.plan_files

    def resized(self):
        tasks = list(real(self))
        for t in tasks:
            _set(t.file, t.file.file_size_in_bytes, os.path.getsize(path))
        return tasks

    monkeypatch.setattr(DataScan, "plan_files", resized)
    _, _, rows = _check(tbl, "pyiceberg", "not the table's current columns")
    assert rows == ["(1, 'a', 1)"]


@pytest.mark.parametrize("change", ["ms", "ns", "int16", "extra", "nested"])
def test_one_file_that_differs_among_many(cat, change):
    """Every footer is looked at, not only the first."""
    data = pa.table({"id": pa.array([1], pa.int64()),
                     "t": pa.array([dt.datetime(2024, 1, 1)], pa.timestamp("us")),
                     "n": pa.array([1], pa.int32())})
    tbl = _table(cat, data)
    for _ in range(3):
        tbl.append(data)
    src = IcebergSource(cat.load_table("ns.a"))
    assert src._file_plan().why is None
    path = _files(src.table)[-1]
    t = pq.read_table(path)
    f = t.schema
    if change in ("ms", "ns"):
        t = t.cast(f.set(1, f.field(1).with_type(pa.timestamp(change))))
    elif change == "int16":
        t = t.cast(f.set(2, f.field(2).with_type(pa.int16())))
    elif change == "extra":
        t = t.append_column("e", pa.array([1]))
    else:
        t = t.set_column(2, "n", pa.array([[1]], pa.list_(pa.int32())))
    pq.write_table(t, path)
    plan = IcebergSource(cat.load_table("ns.a"))._file_plan()
    assert plan.why and "not the table's current columns" in plan.why


@pytest.mark.parametrize("table_required", [False, True])
def test_nullability(cat, table_required):
    """A file may promise more than the table (Spark does), not less."""
    s = SIMPLE.schema.set(0, SIMPLE.schema.field(0).with_nullable(not table_required))
    tbl = _table(cat, SIMPLE.cast(s))
    tbl.append(SIMPLE.cast(s))
    tbl = cat.load_table("ns.a")
    assert IcebergSource(tbl)._file_plan().why is None
    path = _files(tbl)[-1]
    t = pq.read_table(path)
    pq.write_table(t.cast(t.schema.set(0, t.schema.field(0).with_nullable(table_required))), path)
    src = IcebergSource(tbl)
    if table_required:
        assert "not the table's current columns" in src._file_plan().why
    else:
        assert src._file_plan().why is None and len(src._file_plan().samples) == 2
        assert len(src.to_relation(duckdb.connect()).fetchall()) == 6


# --- delete files, other formats, empty tables --------------------------------------------------


def test_position_deletes_go_through_pyiceberg(cat, tmp_path, monkeypatch):
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
    from pyiceberg.table import FileScanTask

    tbl = _table(cat, SIMPLE)
    real = DataScan.plan_files
    path = tmp_path / "del.parquet"

    def with_delete(self):
        out = []
        for t in real(self):
            pq.write_table(pa.table({"file_path": [t.file.file_path], "pos": pa.array([1], pa.int64())}), path)
            d = DataFile.from_args(content=DataFileContent.POSITION_DELETES, file_path="file://" + path.as_posix(),
                                   file_format=FileFormat.PARQUET, record_count=1,
                                   file_size_in_bytes=os.path.getsize(path))
            out.append(FileScanTask(t.file, delete_files={d}))
        return out

    monkeypatch.setattr(DataScan, "plan_files", with_delete)
    _, _, rows = _check(tbl, "pyiceberg", "delete files")
    assert len(rows) == 2


def test_equality_deletes_stay_an_error(cat, monkeypatch):
    def refuse(self):
        raise ValueError("PyIceberg does not yet support equality deletes: x")

    src = IcebergSource(_table(cat, SIMPLE))
    monkeypatch.setattr(DataScan, "plan_files", refuse)
    with pytest.raises(DiffError, match="equality delete"):
        diff(src, src, ["id"])


def test_a_data_file_that_is_not_parquet(cat, monkeypatch):
    from pyiceberg.manifest import FileFormat

    tbl = _table(cat, SIMPLE)
    real = DataScan.plan_files

    def orc(self):
        tasks = list(real(self))
        for t in tasks:
            _set(t.file, t.file.file_format, FileFormat.ORC)
        return tasks

    monkeypatch.setattr(DataScan, "plan_files", orc)
    assert IcebergSource(tbl)._file_plan().why == "a data file is not Parquet"


def test_empty_tables(cat):
    never = cat.create_table("ns.never", schema=SIMPLE.schema)
    _check(never, "pyiceberg", "no data files")
    emptied = _table(cat, SIMPLE)
    emptied.delete("id > 0")
    _check(cat.load_table("ns.a"), "pyiceberg", "no data files")
    zero = _table(cat, SIMPLE.slice(0, 0), "zero")
    _check(zero, IcebergSource(zero)._file_plan().why and "pyiceberg" or "duckdb")


def test_a_row_filter_and_a_remote_table_go_through_pyiceberg(cat, monkeypatch):
    tbl = _table(cat, SIMPLE)
    src = IcebergSource(tbl, row_filter="id > 1")
    assert len(src.to_relation(duckdb.connect()).fetchall()) == 2
    assert src.read_info == {"reader": "pyiceberg", "reason": "a row filter is set"}

    planned = []
    monkeypatch.setattr(DataScan, "plan_files", lambda self: planned.append(1) or [])
    plan = _iceberg_files.examine(tbl.scan(), "s3://key:secret@bucket/t")
    assert plan.why == "the table is not on a local disk" and not planned

    class OtherIO(type(tbl.io)):
        pass

    scan = tbl.scan()
    scan.io = OtherIO()
    assert _iceberg_files.examine(scan, tbl.location()).why == "the table is not on a local disk"


# --- snapshots, and files that change -----------------------------------------------------------


def test_snapshots_branches_and_tags(cat):
    tbl = _table(cat, SIMPLE)
    first = tbl.current_snapshot().snapshot_id
    tbl.manage_snapshots().create_branch(first, "br").create_tag(first, "tg").commit()
    tbl.append(SIMPLE)
    tbl = cat.load_table("ns.a")
    for kw, n in (({}, 6), ({"snapshot_id": first}, 3), ({"ref": "br"}, 3), ({"ref": "tg"}, 3),
                  ({"parent": True}, 3)):
        assert len(_check(tbl, "duckdb", **kw)[2]) == n
    src = IcebergSource(tbl)
    con = duckdb.connect()
    assert len(src.to_relation(con).fetchall()) == 6
    src.snapshot_id = first  # the files looked at before belong to another snapshot
    assert len(src.to_relation(con).fetchall()) == 3


def test_a_commit_during_the_comparison_is_not_seen(cat):
    a, b = _table(cat, SIMPLE), _table(cat, SIMPLE, "b")
    with diff(IcebergSource(a), IcebergSource(b), ["id"]) as r:
        cat.load_table("ns.a").append(SIMPLE)
        assert r.summary()["added"] == r.summary()["removed"] == 0
        got = r.check_inputs()
        assert got["status"] == "unchanged" and got["left"]["read"] == "per query"
        assert r.engine["read"]["left"] == {"reader": "duckdb", "data_files": 1}


def _cli(cat, monkeypatch, *args):
    # PyIceberg reads its environment variables only when it is imported
    monkeypatch.setattr("pyiceberg.catalog.load_catalog", lambda name, **kw: cat)
    return runner.invoke(app, ["iceberg:t/ns.a", "iceberg:t/ns.b", "-k", "id", *args])


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("what", ["missing", "cut", "garbage", "empty"])
def test_a_missing_or_broken_file_is_exit_2(cat, monkeypatch, engine, what):
    data = pa.table({"id": pa.array(range(5000), pa.int64()), "v": [f"v{i * 7919}" for i in range(5000)]})
    a, _ = _table(cat, data), _table(cat, data, "b")
    r = _cli(cat, monkeypatch, "--engine", engine)
    assert r.exit_code == 0, r.output
    path, = _files(a)
    raw = open(path, "rb").read()
    if what == "missing":
        os.unlink(path)
    else:
        broken = {"cut": raw[: len(raw) // 2], "empty": b"",
                  "garbage": raw[:4] + b"\xff" * (len(raw) // 2) + raw[4 + len(raw) // 2:]}[what]
        open(path, "wb").write(broken)
    r = _cli(cat, monkeypatch, "--engine", engine)
    assert r.exit_code == 2, r.output


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("step", ["planned", "read", "reported"])
@pytest.mark.parametrize("what", ["replaced", "removed"])
def test_a_file_that_changes_during_the_comparison_is_exit_2(cat, monkeypatch, engine, step, what):
    import lakesift.result as result

    tbl = _table(cat, SIMPLE)
    _table(cat, SIMPLE, "b")
    path, = _files(tbl)
    done = []

    def change():
        if done:
            return
        done.append(1)
        if what == "removed":
            os.unlink(path)
        else:
            t = pq.read_table(path)
            pq.write_table(pa.concat_tables([t, t.slice(0, 1)]), path)

    if step == "planned":
        real = _iceberg_files.examine
        monkeypatch.setattr(_iceberg_files, "examine", lambda *a: [real(*a), change()][0])
    elif step == "read":
        real = _iceberg_files.relation
        monkeypatch.setattr(_iceberg_files, "relation", lambda *a: [real(*a), change()][0])
    else:
        real = result.DiffResult.check_inputs
        monkeypatch.setattr(result.DiffResult, "check_inputs", lambda self: [change(), real(self)][1])
    r = _cli(cat, monkeypatch, "--engine", engine)
    assert done and r.exit_code == 2, r.output


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_a_changed_row_with_a_nan_key_is_found(cat, engine):
    """PyIceberg leaves NaN out of a file's min and max, by which DuckDB 2.0 skips row groups."""
    nan, rest = float("nan"), [float(i) for i in range(20000)]
    for name, v in (("a", 1), ("b", 2)):
        tbl = _table(cat, pa.table({"id": [nan, -5.0], "v": [v, 1]}), name)
        tbl.append(pa.table({"id": rest, "v": [1] * len(rest)}))
    left, right = (IcebergSource(cat.load_table(f"ns.{n}")) for n in "ab")
    with diff(left, right, ["id"], engine=engine) as r:
        assert left.read_info["reader"] == right.read_info["reader"] == "duckdb"
        s = r.summary()
        assert (s["changed"], s["added"], s["removed"]) == (1, 0, 0)


# --- random tables, whole comparisons -----------------------------------------------------------


def _random(rng, ids):
    pick = lambda vals: [rng.choice(vals) for _ in ids]  # noqa: E731
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "k": pa.array([str(i % 3) for i in ids]),
        "s": pa.array(pick([None, "", "a", "A ", "é"])),
        "f": pa.array(pick([None, -0.0, 0.0, float("nan"), 1.5]), pa.float32()),
        "m": pa.array(pick([None, Decimal("1.10"), Decimal("-3.00")]), pa.decimal128(12, 2)),
        "t": pa.array(pick([None, dt.datetime(2024, 1, 1, tzinfo=UTC), dt.datetime(1960, 1, 1, 0, 0, 0, 1, UTC)]),
                      pa.timestamp("us", tz="UTC")),
    })


@pytest.mark.parametrize("seed", range(SEEDS))
def test_random_comparisons_do_not_depend_on_the_reader(cat, monkeypatch, seed):
    rng = random.Random(seed)
    for name in ("a", "b"):
        ids = [i for i in range(60) if rng.random() < 0.9]
        data = _random(random.Random(seed), ids)
        tbl = cat.create_table(f"ns.{name}", schema=data.schema)
        if rng.random() < 0.5:
            with tbl.update_spec() as u:
                u.add_identity("k")
        cut = sorted(rng.sample(range(len(ids)), 3))
        for lo, hi in zip([0] + cut, cut + [len(ids)]):
            tbl.append(data.slice(lo, hi - lo))
        if rng.random() < 0.5:
            tbl.delete(f"id == {rng.choice(ids)}")
        if name == "b" and rng.random() < 0.4:
            with tbl.update_schema() as u:
                u.rename_column("s", "s2")

    def run():
        out = []
        for kw in ({}, {"engine": "bucket"}, {"columns": ["s", "m"]}, {"exclude": ["t"]},
                   {"ignore_case": True, "tolerance": 0.1}):
            left, right = (IcebergSource(cat.load_table(f"ns.{n}")) for n in "ab")
            try:
                with diff(left, right, ["id"], **kw) as r:
                    buf = io.StringIO()
                    r.write_json(buf, show_values=True)
                    got = json.loads(buf.getvalue())
            except DiffError as e:
                got = {"error": str(e)}
            got.pop("inputs", None)
            for k in ("added", "removed", "changed_cells"):  # their order is not promised
                got[k] = sorted(got.get(k) or [], key=repr)
            (got.get("engine") or {}).pop("read", None)
            out.append(got)
        return out, (left.read_info["reader"], right.read_info["reader"])

    fast, readers = run()
    assert "duckdb" in readers
    monkeypatch.setattr(IcebergSource, "_file_plan", lambda self, **k: _iceberg_files.Plan("asked by the test"))
    slow, readers = run()
    assert readers == ("pyiceberg", "pyiceberg")
    assert fast == slow
