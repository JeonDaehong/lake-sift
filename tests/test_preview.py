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

"""Metadata-only preview. The whole module is skipped if pyiceberg isn't installed.

The bounds `preview()` reports are claims about what a real `diff()` would find, so most
tests here assert the claim *and* cross-check it against an actual diff of the same two
snapshots. A bound that doesn't hold is the one bug this feature cannot have.
"""

from __future__ import annotations

import os

import pyarrow as pa
import pytest

pytest.importorskip("pyiceberg")
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402
from pyiceberg.expressions import EqualTo  # noqa: E402
from pyiceberg.transforms import IdentityTransform  # noqa: E402

from lakesift import IcebergSource, ParquetSource, diff, preview  # noqa: E402
from lakesift.core import DiffError  # noqa: E402


def _table(tmp_path, name: str, data: pa.Table, *, partition_on: str | None = None):
    """Create one Iceberg table in a local SQL catalog, optionally partitioned."""
    wh = tmp_path / f"wh_{name}"
    os.makedirs(wh, exist_ok=True)
    cat = SqlCatalog(
        name,
        uri=f"sqlite:///{tmp_path / (name + '.db')}",
        warehouse="file://" + str(wh).replace("\\", "/"),
    )
    cat.create_namespace("ns")
    t = cat.create_table(f"ns.{name}", schema=data.schema)
    if partition_on:
        with t.update_spec() as us:
            us.add_field(partition_on, IdentityTransform(), partition_on)
    t.append(data)
    return t


def _orders(ids, dt, amounts, statuses):
    return pa.table(
        {
            "order_id": pa.array(ids, pa.int64()),
            "dt": [dt] * len(ids),
            "amount": pa.array(amounts, pa.float64()),
            "status": statuses,
        }
    )


@pytest.fixture()
def orders(tmp_path):
    """A dt-partitioned table with two snapshots' worth of history.

    Returns (table, snap_a) where snap_a holds dt=2026-07-13 and dt=2026-07-14.
    """
    t = _table(tmp_path, "orders", _orders([1, 2], "2026-07-13", [10.0, 20.0], ["paid", "paid"]),
               partition_on="dt")
    t.append(_orders([3, 4], "2026-07-14", [30.0, 40.0], ["paid", "pending"]))
    t.refresh()
    return t, t.current_snapshot().snapshot_id


def _snap(t):
    """Take a fresh snapshot id after a write."""
    t.refresh()
    return t.current_snapshot().snapshot_id


def test_identical_snapshots_are_provably_identical(orders):
    """The strong claim: same snapshot on both sides, nothing to scan, no data read."""
    t, a = orders
    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=a), key=["order_id"])
    assert p.is_empty()
    assert p.rows_to_scan == 0 and p.bytes_to_scan == 0
    assert p.files_differing == 0
    assert p.files_shared == p.files_left == p.files_right


def test_shared_files_are_excluded_from_the_scan(orders):
    """Appending a file leaves the existing files shared, so only the new one is scanned."""
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    assert not p.is_empty()
    assert p.files_shared == 2  # the two original data files, untouched
    assert p.files_differing == 1  # only the newly appended file
    assert p.rows_to_scan == 1  # ... and only its single row
    assert p.rows_total == 9  # vs 4 + 5 rows for a full diff
    assert 0 < p.scan_fraction < 0.2


def test_append_is_proven_pure_without_reading_data(orders):
    """Disjoint key ranges prove no existing row can have been modified."""
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    assert p.is_pure_append()
    assert p.max_changed_rows == 0
    assert p.provably_added == 1
    assert p.provably_removed == 0

    # the proof matches what a real diff actually finds
    with diff(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"]) as r:
        assert r.summary() == {
            "added": 1, "removed": 0, "changed": 0, "changed_cells": 0, "schema_changes": 0,
        }


def test_overwrite_bounds_hold_against_the_real_diff(orders):
    """An in-place edit overlaps on key, so it is reported as 'may have changed' — and the
    upper bound must actually bound the real diff."""
    t, a = orders
    t.overwrite(_orders([1, 2], "2026-07-13", [10.0, 999.0], ["paid", "REFUNDED"]),
                overwrite_filter=EqualTo("dt", "2026-07-13"))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    assert not p.is_pure_append()  # keys overlap -> cannot rule out a modification
    assert p.max_changed_rows == 2

    with diff(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"]) as r:
        s = r.summary()
    assert s["changed"] <= p.max_changed_rows  # the upper bound holds
    assert s["added"] >= p.provably_added  # the lower bounds hold
    assert s["removed"] >= p.provably_removed


def test_partitions_touched_are_listed(orders):
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    assert p.partitions_touched == [{"dt": "2026-07-15"}]


def test_without_key_reports_cost_but_no_proofs(orders):
    """The file-set facts don't need a key; the key-range proofs do."""
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b))
    assert p.rows_to_scan == 1  # cost is still known
    assert not p.key_pruned
    assert not p.is_pure_append()  # no key -> nothing is proven about modifications
    assert p.max_changed_rows == 0


def test_branch_preview_for_wap(orders):
    """Write-Audit-Publish: preview the staging branch against main before merging."""
    t, a = orders
    t.manage_snapshots().create_branch(a, "staging").commit()
    t.refresh()
    t.append(_orders([9], "2026-07-16", [90.0], ["new"]), branch="staging")
    t.refresh()

    p = preview(IcebergSource(t, ref="main"), IcebergSource(t, ref="staging"), key=["order_id"])
    assert p.is_pure_append()
    assert p.provably_added == 1


def test_schema_change_between_tables_is_reported(tmp_path):
    """A dropped column shows up in the preview, and keeps it from claiming 'identical'."""
    data = _orders([1], "2026-07-13", [10.0], ["paid"])
    left = _table(tmp_path, "sl", data)
    right = _table(tmp_path, "sr", data.drop_columns(["status"]))

    p = preview(IcebergSource(left), IcebergSource(right), key=["order_id"])
    assert [(c.column, c.kind) for c in p.schema_changes] == [("status", "removed")]
    assert not p.is_empty()


def test_unrelated_tables_share_nothing(tmp_path):
    """Two different tables share no files, so the preview says a full scan is needed."""
    left = _table(tmp_path, "l", _orders([1, 2], "2026-07-13", [10.0, 20.0], ["paid", "paid"]))
    right = _table(tmp_path, "r", _orders([1, 2], "2026-07-13", [10.0, 20.0], ["paid", "paid"]))

    p = preview(IcebergSource(left), IcebergSource(right), key=["order_id"])
    assert p.files_shared == 0
    assert p.rows_to_scan == p.rows_total  # nothing can be pruned
    assert not p.is_empty()  # identical *values*, but that is not provable from metadata


def test_non_iceberg_source_is_rejected(tmp_path):
    import pyarrow.parquet as pq

    t = _table(tmp_path, "ice", _orders([1], "2026-07-13", [10.0], ["paid"]))
    ppath = tmp_path / "x.parquet"
    pq.write_table(_orders([1], "2026-07-13", [10.0], ["paid"]), ppath)

    with pytest.raises(DiffError, match="data files"):
        preview(ParquetSource(str(ppath)), IcebergSource(t), key=["order_id"])


def test_data_files_reports_decoded_bounds_and_partition(orders):
    """The adapter decodes manifest bounds into real values keyed by column name."""
    t, _ = orders
    files = IcebergSource(t).data_files()
    assert len(files) == 2
    f = next(f for f in files if f.partition == {"dt": "2026-07-13"})
    assert f.record_count == 2
    assert f.size_bytes > 0
    assert f.lower_bounds["order_id"] == 1 and f.upper_bounds["order_id"] == 2
    # A float column's bounds leave NaN out, and PyIceberg records no NaN counts, so a
    # float bound cannot be trusted and is dropped (see test_nan_float_key_*).
    assert "amount" not in f.lower_bounds and "amount" not in f.upper_bounds
    assert f.delete_files == frozenset()


def test_to_dict_shape(orders):
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)

    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    d = p.to_dict(show_values=True)
    assert d["identical"] is False
    assert d["bounds"]["pure_append"] is True
    assert d["bounds"]["provably_added"] == 1
    assert d["files"]["shared"] == 2
    assert d["scan"]["rows_to_scan"] == 1
    assert d["partitions_touched"] == [{"dt": "2026-07-15"}]
    # partition values are column values: masked by default, one entry per partition
    masked = p.to_dict()
    assert masked["values"] == "masked"
    assert str(masked["partitions_touched"]) == "[{'dt': ***}]"
    assert "2026-07-15" not in p.to_json()


# --- renderers -------------------------------------------------------------


def _rendered(p) -> str:
    from io import StringIO

    from rich.console import Console

    from lakesift.render.human import render_preview_human

    buf = StringIO()
    # color_system=None drops every style, also when FORCE_COLOR is set.
    render_preview_human(p, console=Console(file=buf, width=120, color_system=None))
    return buf.getvalue()


def test_human_render_states_the_proof(orders):
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)
    out = _rendered(preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"]))

    assert "blast radius" in out
    assert "2 shared" in out  # the files that never get read
    assert "1 of 9" in out  # rows to scan vs a full diff
    assert "pure append" in out
    assert "1 row" in out and "1 rows" not in out  # singular


def test_human_render_identical(orders):
    t, a = orders
    out = _rendered(preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=a), key=["order_id"]))
    assert "provably identical" in out


def test_human_render_without_key_points_at_it(orders):
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)
    out = _rendered(preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b)))
    assert "pass --key" in out
    assert "provably added" not in out  # the proof section is absent without a key


def test_human_render_is_console_encodable(orders):
    """Human output must survive a Windows cp949 console (no em dash, no emoji)."""
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)
    out = _rendered(preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"]))
    out.encode("cp949")  # raises UnicodeEncodeError if a renderer regresses


def test_markdown_render(orders):
    from lakesift.render.markdown import render_preview_markdown

    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)
    md = render_preview_markdown(
        preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    )
    assert md.startswith("### lake-sift preview")
    assert "Blast radius" in md and "Proof" in md
    assert "pure append" in md


def test_markdown_render_identical(orders):
    from lakesift.render.markdown import render_preview_markdown

    t, a = orders
    md = render_preview_markdown(
        preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=a), key=["order_id"])
    )
    assert "Provably identical" in md


# --- soundness regressions -------------------------------------------------
# Each of these once made preview() claim more than it could prove.


def test_differing_projections_are_not_called_identical(orders):
    """Same files, different columns read -> the rows are NOT identical.

    Regression: file identity ignored the projection, so preview called these
    'provably identical' (exit 0) while a real diff reports schema changes.
    """
    t, a = orders
    left = IcebergSource(t, snapshot_id=a, selected_fields=["order_id", "amount"])
    right = IcebergSource(t, snapshot_id=a, selected_fields=["order_id", "status"])

    p = preview(left, right, key=["order_id"])
    assert not p.is_empty()
    assert p.files_shared == 0  # same paths, but not the same read

    with diff(left, right, key=["order_id"]) as r:
        assert not r.is_empty()  # the real diff agrees the sides differ


def test_identical_projections_still_share_files(orders):
    """The projection discriminates identity, but only when it actually differs."""
    t, a = orders
    left = IcebergSource(t, snapshot_id=a, selected_fields=["order_id", "amount"])
    right = IcebergSource(t, snapshot_id=a, selected_fields=["order_id", "amount"])
    assert preview(left, right, key=["order_id"]).is_empty()


def test_row_filter_is_refused_rather_than_miscounted(orders):
    """Manifests count whole files, so a filtered scan cannot be bounded.

    Regression: preview reported `provably_added` counting every row of a file, even
    when the filter would have excluded most of them — breaking the lower-bound
    guarantee. Refusing beats quietly reporting a number that isn't true.
    """
    t, a = orders
    filtered = IcebergSource(t, snapshot_id=a, row_filter=EqualTo("status", "paid"))
    with pytest.raises(DiffError, match="filtered scan"):
        preview(filtered, IcebergSource(t, snapshot_id=a), key=["order_id"])
    # ... and the filter is refused on either side
    with pytest.raises(DiffError, match="filtered scan"):
        preview(IcebergSource(t, snapshot_id=a), filtered, key=["order_id"])


def test_row_filter_still_works_for_a_real_diff(orders):
    """Refusing to *preview* a filtered source must not break diffing one."""
    t, a = orders
    left = IcebergSource(t, snapshot_id=a, row_filter=EqualTo("status", "paid"))
    right = IcebergSource(t, snapshot_id=a, row_filter=EqualTo("status", "paid"))
    with diff(left, right, key=["order_id"]) as r:
        assert r.is_empty()


# --- NaN keys, merge-on-read deletes, retyped keys ---------------------------


def _one_table(tmp_path, name: str, data: pa.Table, **props):
    wh = tmp_path / f"wh_{name}"
    os.makedirs(wh, exist_ok=True)
    cat = SqlCatalog(
        name,
        uri=f"sqlite:///{tmp_path / (name + '.db')}",
        warehouse="file://" + str(wh).replace("\\", "/"),
    )
    cat.create_namespace("ns")
    t = cat.create_table(f"ns.{name}", schema=data.schema, properties=props)
    t.append(data)
    return t


def _cross_check(t, a, b, key):
    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=key)
    with diff(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=key) as r:
        s = r.summary()
    assert s["changed"] <= p.max_changed_rows, (s, p)
    assert s["added"] >= p.provably_added, (s, p)
    assert s["removed"] >= p.provably_removed, (s, p)
    if p.is_pure_append():
        assert s["changed"] == 0
    return p, s


@pytest.mark.parametrize("ftype", [pa.float64(), pa.float32()])
def test_nan_float_key_is_not_proven_disjoint(tmp_path, ftype):
    """Iceberg float bounds leave NaN out, but a diff pairs NaN keys with each other.

    Regression: keys [NaN, 1.0] overwritten by [NaN, 5.0] with the NaN row's value changed
    had bounds [1, 1] vs [5, 5], so preview proved a pure append (0 changed) while the real
    diff reports the NaN row as changed.
    """
    nan = float("nan")
    t = _one_table(tmp_path, "fk", pa.table({"k": pa.array([nan, 1.0], ftype), "v": ["a", "b"]}))
    a = _snap(t)
    t.overwrite(pa.table({"k": pa.array([nan, 5.0], ftype), "v": ["CHANGED", "b"]}))
    b = _snap(t)

    p, s = _cross_check(t, a, b, ["k"])
    assert s["changed"] == 1
    assert not p.is_pure_append()


def test_nan_in_composite_key_float_part(tmp_path):
    """A float column of a composite key cannot prove disjointness either; an integer
    column of the same key still can."""
    nan = float("nan")
    t = _one_table(tmp_path, "ck", pa.table({
        "g": pa.array([1, 1], pa.int64()), "k": pa.array([nan, 1.0]), "v": ["a", "b"],
    }))
    a = _snap(t)
    t.overwrite(pa.table({"g": pa.array([1, 1], pa.int64()), "k": pa.array([nan, 5.0]), "v": ["X", "b"]}))
    b = _snap(t)
    p, s = _cross_check(t, a, b, ["g", "k"])
    assert s["changed"] == 1 and not p.is_pure_append()

    # disjoint on the integer column -> still provable
    t.append(pa.table({"g": pa.array([9], pa.int64()), "k": pa.array([nan]), "v": ["n"]}))
    c = _snap(t)
    p, s = _cross_check(t, b, c, ["g", "k"])
    assert p.is_pure_append() and p.provably_added == 1


def test_float_bounds_are_kept_when_the_file_records_no_nan(tmp_path, monkeypatch):
    """A writer that records nan_value_counts = 0 makes the float bound sound again."""
    t = _one_table(tmp_path, "fz", pa.table({"k": pa.array([1.0, 2.0]), "v": ["a", "b"]}))
    src = IcebergSource(t)
    real_scan = src._scan

    class _Scan:
        def __init__(self, scan):
            self._scan = scan

        def plan_files(self):
            from types import SimpleNamespace

            for task in self._scan.plan_files():
                f = task.file
                fake = SimpleNamespace(
                    **{n: getattr(f, n) for n in (
                        "file_path", "record_count", "file_size_in_bytes", "spec_id",
                        "partition", "lower_bounds", "upper_bounds",
                    )},
                    nan_value_counts={1: 0},
                )
                yield SimpleNamespace(file=fake, delete_files=task.delete_files)

    monkeypatch.setattr(src, "_scan", lambda fields: _Scan(real_scan(fields)))
    f = src.data_files()[0]
    assert f.lower_bounds["k"] == 1.0 and f.upper_bounds["k"] == 2.0


def _add_position_delete(t, target_path, positions, tmp_path):
    """Commit a position-delete file against `target_path` (merge-on-read)."""
    import pyarrow.parquet as pq
    from pyiceberg.manifest import DataFile, DataFileContent, FileFormat

    target = next(task.file for task in t.scan().plan_files() if task.file.file_path == target_path)
    path = tmp_path / f"pos-{len(positions)}.parquet"
    pq.write_table(
        pa.table({"file_path": [target_path] * len(positions), "pos": pa.array(positions, pa.int64())}),
        path,
    )
    df = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path="file://" + str(path).replace("\\", "/"),
        file_format=FileFormat.PARQUET,
        partition=target.partition,
        record_count=len(positions),
        file_size_in_bytes=os.path.getsize(path),
    )
    df.spec_id = target.spec_id
    with t.transaction() as tx:
        with tx.update_snapshot().fast_append() as fa:
            fa.append_data_file(df)


def test_merge_on_read_deletes_do_not_inflate_lower_bounds(tmp_path):
    """record_count counts rows before deletes, so it is not a lower bound on what a
    file with deletes yields.

    Regression: rows appended and then removed by a position delete were reported as
    'provably added' (2) while the real diff adds nothing.
    """
    t = _one_table(tmp_path, "mor", pa.table({"k": pa.array([1, 2, 3], pa.int64()), "v": ["a", "b", "c"]}),
                   **{"format-version": "2"})
    a = _snap(t)
    t.append(pa.table({"k": pa.array([10, 11], pa.int64()), "v": ["x", "y"]}))
    t.refresh()
    new_file = next(task.file.file_path for task in t.scan().plan_files() if task.file.record_count == 2)
    _add_position_delete(t, new_file, [0, 1], tmp_path)
    b = _snap(t)

    p, s = _cross_check(t, a, b, ["k"])
    assert p.has_deletes
    assert s == {"added": 0, "removed": 0, "changed": 0, "changed_cells": 0, "schema_changes": 0}
    assert p.provably_added == 0
    assert not p.is_empty()  # the delete makes the files differ; nothing is proven identical


def test_retyped_key_column_is_not_used_for_proofs(tmp_path):
    """Bounds of a key whose type differs between the sides live in different domains."""
    left = _one_table(tmp_path, "rl", pa.table({"k": pa.array([1, 2], pa.int32()), "v": ["a", "b"]}))
    right = _one_table(tmp_path, "rr", pa.table({"k": pa.array([5, 6], pa.int64()), "v": ["a", "b"]}))
    p = preview(IcebergSource(left), IcebergSource(right), key=["k"])
    assert [c.column for c in p.schema_changes] == ["k"]
    assert not p.is_pure_append()
    assert p.provably_added == 0 and p.provably_removed == 0


# --- NULL keys --------------------------------------------------------------------------------


def _null_key_append(tmp_path):
    t = _one_table(tmp_path, "nk", pa.table({"k": pa.array([None, 1], pa.int64()), "v": ["a", "b"]}))
    a = _snap(t)
    t.append(pa.table({"k": pa.array([9], pa.int64()), "v": ["n"]}))
    return t, a, _snap(t)


def test_null_key_blocks_the_key_range_proofs(tmp_path):
    """Bounds leave NULLs out, and a real diff refuses NULL keys (exit 2), so a table that
    may hold one gets no key-range proof."""
    t, a, b = _null_key_append(tmp_path)
    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["k"])
    assert p.key_may_be_null
    assert not p.is_pure_append()
    assert p.provably_added == 0 and p.provably_removed == 0
    assert p.to_dict()["bounds"]["key_may_be_null"] is True
    with pytest.raises(DiffError, match="NULL"):
        diff(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["k"])


def test_null_key_is_named_in_the_renders(tmp_path):
    import io

    from rich.console import Console

    from lakesift.render.human import render_preview_human
    from lakesift.render.markdown import render_preview_markdown

    t, a, b = _null_key_append(tmp_path)
    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["k"])
    buf = io.StringIO()
    render_preview_human(p, console=Console(file=buf, width=200, color_system=None))
    for text in (buf.getvalue(), render_preview_markdown(p)):
        assert "may hold NULL" in text.replace("\n", " ")
        assert "pure append" not in text


def test_key_without_nulls_keeps_its_proofs(orders):
    t, a = orders
    t.append(_orders([5], "2026-07-15", [50.0], ["new"]))
    b = _snap(t)
    p = preview(IcebergSource(t, snapshot_id=a), IcebergSource(t, snapshot_id=b), key=["order_id"])
    assert not p.key_may_be_null and p.is_pure_append()
