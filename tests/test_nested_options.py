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

"""--tolerance and --ignore-case leave LIST, STRUCT and MAP columns alone.

Those options apply to scalar columns. Numbers and text inside a nested column are compared
exactly, and the option still applies to the scalar columns beside it.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff

NESTED = {
    "list": (pa.list_(pa.float64()), [1.0, 2.0], [1.0, 2.001]),
    "struct": (pa.struct([("x", pa.float64())]), {"x": 1.0}, {"x": 1.001}),
    "map": (pa.map_(pa.string(), pa.float64()), [("a", 1.0)], [("a", 1.001)]),
}


def _run(tmp_path, typ, lval, rval, **kw):
    left = pa.table({"id": [1], "n": pa.array([lval], typ), "f": [1.0]})
    right = pa.table({"id": [1], "n": pa.array([rval], typ), "f": [1.004]})
    pq.write_table(left, tmp_path / "l.parquet")
    pq.write_table(right, tmp_path / "r.parquet")
    with diff(
        ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet"), key=["id"], **kw
    ) as res:
        return {c.column for c in res.changed_cells}


@pytest.mark.parametrize("kind", sorted(NESTED))
def test_tolerance_skips_nested_columns(tmp_path, kind):
    typ, lval, rval = NESTED[kind]
    assert _run(tmp_path, typ, lval, rval, tolerance=0.01) == {"n"}


@pytest.mark.parametrize("kind", sorted(NESTED))
def test_tolerance_keeps_equal_nested_values_equal(tmp_path, kind):
    typ, lval, _ = NESTED[kind]
    assert _run(tmp_path, typ, lval, lval, tolerance=0.01) == set()


def test_ignore_case_skips_nested_text(tmp_path):
    typ = pa.list_(pa.string())
    left = pa.table({"id": [1], "n": pa.array([["a"]], typ), "s": ["A"]})
    right = pa.table({"id": [1], "n": pa.array([["A"]], typ), "s": ["a"]})
    pq.write_table(left, tmp_path / "l.parquet")
    pq.write_table(right, tmp_path / "r.parquet")
    with diff(
        ParquetSource(tmp_path / "l.parquet"),
        ParquetSource(tmp_path / "r.parquet"),
        key=["id"],
        ignore_case=True,
    ) as res:
        assert {c.column for c in res.changed_cells} == {"n"}
