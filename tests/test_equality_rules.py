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

"""One set of equality rules for keys, values, duplicate rows and --tolerance.

- -0.0 equals 0.0.
- NaN equals NaN, and nothing else.
- NULL equals NULL; an empty string is a value and does not equal NULL.
- A NULL key is refused (exit 2).
The same holds inside LIST/STRUCT/MAP values and between columns of different numeric types.
"""

from __future__ import annotations

import math

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff
from lakesift.core import DiffError

NAN, INF = math.nan, math.inf

# (left value, right value, type of left, type of right, equal?)
CASES = [
    (-0.0, 0.0, pa.float64(), pa.float64(), True),
    (NAN, NAN, pa.float64(), pa.float64(), True),
    (NAN, 1.0, pa.float64(), pa.float64(), False),
    (INF, INF, pa.float64(), pa.float64(), True),
    (INF, -INF, pa.float64(), pa.float64(), False),
    (None, None, pa.float64(), pa.float64(), True),
    (None, NAN, pa.float64(), pa.float64(), False),
    ("", None, pa.string(), pa.string(), False),
    ("", "", pa.string(), pa.string(), True),
    (-0.0, 0, pa.float64(), pa.int64(), True),
    (NAN, NAN, pa.float32(), pa.float64(), True),
    (-0.0, 0.0, pa.float32(), pa.float64(), True),
]
IDS = [f"{l!r}-{r!r}-{lt}-{rt}" for l, r, lt, rt, _ in CASES]


def _write(tmp_path, left, right):
    pq.write_table(left, tmp_path / "l.parquet")
    pq.write_table(right, tmp_path / "r.parquet")
    return ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet")


@pytest.mark.parametrize("lv, rv, lt, rt, equal", CASES, ids=IDS)
@pytest.mark.parametrize("tolerance", [None, 0.5])
def test_values(tmp_path, lv, rv, lt, rt, equal, tolerance):
    if tolerance is not None and pa.types.is_string(lt):
        pytest.skip("tolerance applies to numbers")
    l, r = _write(
        tmp_path,
        pa.table({"id": [1], "v": pa.array([lv], lt)}),
        pa.table({"id": [1], "v": pa.array([rv], rt)}),
    )
    with diff(l, r, key=["id"], tolerance=tolerance) as res:
        assert (res.summary()["changed"] == 0) is equal


@pytest.mark.parametrize("lv, rv, lt, rt, equal", CASES, ids=IDS)
def test_duplicate_rows(tmp_path, lv, rv, lt, rt, equal):
    l, r = _write(
        tmp_path,
        pa.table({"id": [1, 1], "v": pa.array([lv, lv], lt)}),
        pa.table({"id": [1, 1], "v": pa.array([rv, rv], rt)}),
    )
    with diff(l, r, key=["id"], allow_duplicates=True) as res:
        s = res.summary()
        assert (s["added"] == s["removed"] == 0) is equal


@pytest.mark.parametrize(
    "lv, rv, lt, rt, equal", [c for c in CASES if c[0] is not None and c[1] is not None]
)
def test_keys(tmp_path, lv, rv, lt, rt, equal):
    l, r = _write(
        tmp_path,
        pa.table({"k": pa.array([lv], lt), "v": [1]}),
        pa.table({"k": pa.array([rv], rt), "v": [1]}),
    )
    with diff(l, r, key=["k"]) as res:
        s = res.summary()
        assert (s["added"] == s["removed"] == 0) is equal


@pytest.mark.parametrize("value", [None])
def test_null_key_is_refused(tmp_path, value):
    l, r = _write(
        tmp_path,
        pa.table({"k": pa.array([value, "a"], pa.string()), "v": [1, 2]}),
        pa.table({"k": pa.array(["", "a"], pa.string()), "v": [1, 2]}),
    )
    with pytest.raises(DiffError, match="NULL"):
        diff(l, r, key=["k"])


@pytest.mark.parametrize(
    "lv, rv, equal",
    [([-0.0], [0.0], True), ([NAN], [NAN], True), ([NAN], [1.0], False), ([None], [NAN], False)],
)
def test_inside_lists(tmp_path, lv, rv, equal):
    typ = pa.list_(pa.float64())
    l, r = _write(
        tmp_path,
        pa.table({"id": [1], "v": pa.array([lv], typ)}),
        pa.table({"id": [1], "v": pa.array([rv], typ)}),
    )
    with diff(l, r, key=["id"]) as res:
        assert (res.summary()["changed"] == 0) is equal
