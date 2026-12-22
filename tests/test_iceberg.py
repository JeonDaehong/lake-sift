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

"""Iceberg source adapter. The whole module is skipped if pyiceberg isn't installed."""

from __future__ import annotations

import os

import pyarrow as pa
import pytest

pytest.importorskip("pyiceberg")
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402

from lakesift import IcebergSource, ParquetSource, diff  # noqa: E402
from lakesift.core import DiffError  # noqa: E402


def _ice(tmp_path, name: str, data: pa.Table):
    """Create one iceberg table in a local SQL catalog, load data, return the Table."""
    wh = tmp_path / f"wh_{name}"
    os.makedirs(wh, exist_ok=True)
    cat = SqlCatalog(
        name,
        uri=f"sqlite:///{tmp_path / (name + '.db')}",
        warehouse="file://" + str(wh).replace("\\", "/"),
    )
    cat.create_namespace("ns")
    t = cat.create_table(f"ns.{name}", schema=data.schema)
    t.append(data)
    return t


def test_iceberg_cell_diff(tmp_path):
    left = _ice(tmp_path, "left", pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}))
    right = _ice(tmp_path, "right", pa.table({"id": pa.array([2, 3, 4], pa.int64()), "v": ["b", "C", "d"]}))
    with diff(IcebergSource(left), IcebergSource(right), key=["id"]) as r:
        assert [row["id"] for row in r.removed] == [1]
        assert [row["id"] for row in r.added] == [4]
        cells = list(r.changed_cells)
        assert len(cells) == 1 and cells[0].key == {"id": 3}
        assert cells[0].old == "c" and cells[0].new == "C"


def test_iceberg_identical_is_empty(tmp_path):
    data = pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["x", "y"]})
    left = _ice(tmp_path, "a", data)
    right = _ice(tmp_path, "b", data)
    with diff(IcebergSource(left), IcebergSource(right), key=["id"]) as r:
        assert r.is_empty()


def test_iceberg_arrow_schema_is_metadata_only(tmp_path):
    t = _ice(tmp_path, "s", pa.table({"id": pa.array([1], pa.int64()), "v": ["a"], "w": ["b"]}))
    assert set(IcebergSource(t).arrow_schema().names) == {"id", "v", "w"}


def test_iceberg_to_relation_projection(tmp_path):
    import duckdb

    t = _ice(tmp_path, "p", pa.table({"id": pa.array([1], pa.int64()), "v": ["a"], "w": ["b"]}))
    con = duckdb.connect()
    assert IcebergSource(t).to_relation(con, columns=["id", "w"]).columns == ["id", "w"]


def test_iceberg_columns_pushdown_projects_rows(tmp_path):
    """With --columns, added rows show only key + compared columns (pushdown)."""
    left = _ice(tmp_path, "pl", pa.table({"id": pa.array([1], pa.int64()), "v": ["a"], "w": ["x"]}))
    right = _ice(tmp_path, "pr", pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"], "w": ["x", "y"]}))
    with diff(IcebergSource(left), IcebergSource(right), key=["id"], columns=["v"]) as r:
        added = list(r.added)
    assert added and set(added[0].keys()) == {"id", "v"}


def test_iceberg_branch_diff_wap(tmp_path):
    """Write-Audit-Publish: diff a staging branch against main before merging."""
    t = _ice(tmp_path, "wap", pa.table({"id": pa.array([1, 2, 3], pa.int64()), "status": ["paid", "pending", "paid"]}))
    main_snap = t.current_snapshot().snapshot_id
    t.manage_snapshots().create_branch(main_snap, "staging").commit()
    t.refresh()
    # the audited write lands only on the staging branch
    t.append(pa.table({"id": pa.array([4], pa.int64()), "status": ["new"]}), branch="staging")
    t.refresh()

    main = IcebergSource(t, ref="main")
    staging = IcebergSource(t, ref="staging")
    with diff(main, staging, key=["id"]) as r:
        # staging adds order 4 and nothing else changed
        assert [row["id"] for row in r.added] == [4]
        assert list(r.removed) == []
        assert r.summary()["changed_cells"] == 0


def test_iceberg_parent_isolates_the_last_commit(tmp_path):
    """`@^` diffs the current snapshot against its parent: exactly what the job did.

    Uses a single atomic append — the case `@^` is exact for (a writer that splits one
    change across two snapshots, e.g. pyiceberg `overwrite`, is out of scope by design).
    """
    t = _ice(tmp_path, "par", pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}))
    t.append(pa.table({"id": pa.array([3], pa.int64()), "v": ["c"]}))  # the audited commit
    t.refresh()

    now = IcebergSource(t)  # current snapshot
    before = IcebergSource(t, parent=True)  # @^ -> its parent
    with diff(before, now, key=["id"]) as r:
        assert [row["id"] for row in r.added] == [3]  # the commit added exactly id=3
        assert list(r.removed) == [] and r.summary()["changed_cells"] == 0


def test_iceberg_parent_of_explicit_snapshot(tmp_path):
    """`@<id>^` resolves the parent of that specific snapshot, not the current one."""
    t = _ice(tmp_path, "pex", pa.table({"id": pa.array([1], pa.int64()), "v": ["a"]}))
    first = t.current_snapshot().snapshot_id
    t.append(pa.table({"id": pa.array([2], pa.int64()), "v": ["b"]}))
    t.refresh()
    second = t.current_snapshot().snapshot_id

    # parent of the second snapshot == the first snapshot's data
    before = IcebergSource(t, snapshot_id=second, parent=True)
    pinned = IcebergSource(t, snapshot_id=first)
    with diff(before, pinned, key=["id"]) as r:
        assert r.is_empty()


def test_iceberg_parent_of_first_commit_errors(tmp_path):
    """The table's first snapshot has no parent — @^ is a usage error there."""
    t = _ice(tmp_path, "pfc", pa.table({"id": pa.array([1], pa.int64()), "v": ["a"]}))
    src = IcebergSource(t, parent=True)
    with pytest.raises(DiffError, match="no parent"):
        src.to_relation(__import__("duckdb").connect())


def test_iceberg_vs_parquet(tmp_path):
    """Mixed sources: left iceberg, right parquet are compared by the same core."""
    import pyarrow.parquet as pq

    left = _ice(tmp_path, "ice", pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}))
    ppath = tmp_path / "r.parquet"
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "B"]}), ppath)
    with diff(IcebergSource(left), ParquetSource(str(ppath)), key=["id"]) as r:
        assert r.summary()["changed_cells"] == 1


# --- schema evolution across snapshots (2026-12 audit) ---------------------------------------


def _evolving(tmp_path):
    """A table with one data snapshot, then a schema change that rewrites no data file."""
    t = _ice(tmp_path, "evo", pa.table({"id": pa.array([1, 2], pa.int64()), "v": pa.array([10, 20], pa.int64())}))
    return t, t.current_snapshot().snapshot_id


def test_schema_only_between_snapshots_sees_the_snapshot_schema(tmp_path):
    # Before: arrow_schema() returned the table's *current* schema for every snapshot, so
    # --schema-only between an old snapshot and now always said "no schema change".
    from pyiceberg.types import StringType

    from lakesift import schema_diff

    t, s1 = _evolving(tmp_path)
    with t.update_schema() as u:
        u.add_column("extra", StringType())
    t.append(pa.table({"id": pa.array([3], pa.int64()), "v": pa.array([30], pa.int64()), "extra": pa.array(["x"])}))
    res = schema_diff(IcebergSource(t, snapshot_id=s1), IcebergSource(t))
    assert [(c.column, c.kind) for c in res.schema_changes] == [("extra", "added")]


def test_preview_is_not_identical_after_a_column_is_dropped_and_re_added(tmp_path):
    # Before: the data file is shared by both snapshots and the schemas match by name and
    # type, so preview called them "provably identical" (exit 0). But the re-added column is
    # a new field id: the old file has no data for it, so every row now reads v = NULL.
    from pyiceberg.types import LongType

    from lakesift.preview import preview

    t, s1 = _evolving(tmp_path)
    with t.update_schema() as u:
        u.delete_column("v")
    with t.update_schema() as u:
        u.add_column("v", LongType())
    left, right = IcebergSource(t, snapshot_id=s1), IcebergSource(t)
    with diff(left, right, key=["id"]) as r:
        assert r.summary()["changed_cells"] == 2  # the real diff
    assert not preview(left, right, key=["id"]).is_empty()
