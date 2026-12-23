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

"""Timestamps with a time zone and nanosecond precision keep their last digits.

DuckDB's TIMESTAMP WITH TIME ZONE holds microseconds, so these columns are read as UTC
TIMESTAMP_NS instead. Two values one nanosecond apart must not compare equal.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff
from lakesift.core import DiffError

BASE = 1_700_000_000_000_000_001
NS_UTC = pa.timestamp("ns", tz="UTC")


def _pair(tmp_path, left, right):
    lp, rp = tmp_path / "l.parquet", tmp_path / "r.parquet"
    pq.write_table(left, lp)
    pq.write_table(right, rp)
    return ParquetSource(lp), ParquetSource(rp)


def test_value_one_nanosecond_apart_is_a_change(tmp_path):
    l, r = _pair(
        tmp_path,
        pa.table({"id": [1], "v": pa.array([BASE], NS_UTC)}),
        pa.table({"id": [1], "v": pa.array([BASE + 1], NS_UTC)}),
    )
    with diff(l, r, key=["id"]) as res:
        assert res.summary()["changed"] == 1
        assert not res.schema_changes


def test_value_in_another_zone_is_compared_in_utc(tmp_path):
    l, r = _pair(
        tmp_path,
        pa.table({"id": [1], "v": pa.array([BASE], NS_UTC)}),
        pa.table({"id": [1], "v": pa.array([BASE], pa.timestamp("ns", tz="Asia/Tokyo"))}),
    )
    with diff(l, r, key=["id"]) as res:
        assert res.summary()["changed"] == 0


def test_nested_value_one_nanosecond_apart_is_a_change(tmp_path):
    st = pa.struct([("t", NS_UTC)])
    l, r = _pair(
        tmp_path,
        pa.table({"id": [1], "s": pa.array([{"t": BASE}], st)}),
        pa.table({"id": [1], "s": pa.array([{"t": BASE + 1}], st)}),
    )
    with diff(l, r, key=["id"]) as res:
        assert res.summary()["changed"] == 1


def test_keys_one_nanosecond_apart_do_not_pair(tmp_path):
    l, r = _pair(
        tmp_path,
        pa.table({"k": pa.array([BASE], NS_UTC), "v": [1]}),
        pa.table({"k": pa.array([BASE + 1], NS_UTC), "v": [1]}),
    )
    with diff(l, r, key=["k"]) as res:
        s = res.summary()
        assert (s["added"], s["removed"], s["changed"]) == (1, 1, 0)


def test_glob_of_files_is_read_exactly(tmp_path):
    (tmp_path / "l").mkdir()
    (tmp_path / "r").mkdir()
    for i in range(2):
        pq.write_table(pa.table({"id": [i], "v": pa.array([BASE], NS_UTC)}), tmp_path / "l" / f"{i}.parquet")
        pq.write_table(pa.table({"id": [i], "v": pa.array([BASE + i], NS_UTC)}), tmp_path / "r" / f"{i}.parquet")
    l = ParquetSource(str(tmp_path / "l" / "*.parquet"))
    r = ParquetSource(str(tmp_path / "r" / "*.parquet"))
    with diff(l, r, key=["id"]) as res:
        assert res.summary()["changed"] == 1
        assert len(list(res.changed_cells)) == 1


def test_arrow_source_is_read_exactly():
    from lakesift.sources._exact import exact_table

    t = pa.table({"v": pa.array([BASE], NS_UTC), "l": pa.array([[BASE]], pa.list_(NS_UTC))})
    out = exact_table(t)
    assert out.schema.field("v").type == pa.timestamp("ns")
    assert out.schema.field("l").type == pa.list_(pa.timestamp("ns"))
    assert out.column("v").cast(pa.int64())[0].as_py() == BASE


def test_nanosecond_time_is_exact_or_refused(tmp_path):
    """DuckDB before 1.5.x reads a nanosecond TIME as microseconds; then refuse (exit 2)
    rather than call two values one nanosecond apart equal."""
    l, r = _pair(
        tmp_path,
        pa.table({"id": [1], "t": pa.array([1], pa.time64("ns"))}),
        pa.table({"id": [1], "t": pa.array([2], pa.time64("ns"))}),
    )
    try:
        res = diff(l, r, key=["id"])
    except DiffError as exc:
        assert "nanosecond" in str(exc)
        return
    with res:
        assert res.summary()["changed"] == 1


def test_microsecond_time_is_not_refused(tmp_path):
    l, r = _pair(
        tmp_path,
        pa.table({"id": [1], "t": pa.array([1], pa.time64("us"))}),
        pa.table({"id": [1], "t": pa.array([2], pa.time64("us"))}),
    )
    with diff(l, r, key=["id"]) as res:
        assert res.summary()["changed"] == 1
