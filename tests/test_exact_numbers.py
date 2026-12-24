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

"""Columns of different numeric or temporal types are compared exactly.

DuckDB compares BIGINT with DOUBLE (and DECIMAL with DOUBLE, HUGEINT with UHUGEINT) as
doubles, so 2**53 + 1 equals 2**53. lake-sift counts two values of different types as equal
only when each converts to the other's type and back without changing.
"""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff

P53 = 2**53


def _diff(tmp_path, left, right, key=("id",), **kw):
    lp, rp = tmp_path / "l.parquet", tmp_path / "r.parquet"
    pq.write_table(left, lp)
    pq.write_table(right, rp)
    return diff(ParquetSource(lp), ParquetSource(rp), key=list(key), **kw)


def _changed(tmp_path, lv, lt, rv, rt, **kw):
    left = pa.table({"id": list(range(len(lv))), "v": pa.array(lv, lt)})
    right = pa.table({"id": list(range(len(rv))), "v": pa.array(rv, rt)})
    with _diff(tmp_path, left, right, **kw) as res:
        return res.summary()["changed"]


@pytest.mark.parametrize(
    "lv, lt, rv, rt",
    [
        ([P53 + 1], pa.int64(), [float(P53)], pa.float64()),
        ([-(P53 + 1)], pa.int64(), [-float(P53)], pa.float64()),
        ([float(P53)], pa.float64(), [P53 + 1], pa.int64()),
        ([2**64 - 1], pa.uint64(), [float(2**64)], pa.float64()),
        ([Decimal(P53 + 1)], pa.decimal128(20, 0), [float(P53)], pa.float64()),
        ([Decimal("0.1")], pa.decimal128(10, 1), [0.1 + 2**-56], pa.float64()),
        ([0.1], pa.float32(), [0.1], pa.float64()),
        ([1], pa.int64(), [1.5], pa.float64()),
    ],
)
def test_values_that_differ_are_reported(tmp_path, lv, lt, rv, rt):
    assert _changed(tmp_path, lv, lt, rv, rt) == 1


@pytest.mark.parametrize(
    "lv, lt, rv, rt",
    [
        ([P53], pa.int64(), [float(P53)], pa.float64()),
        ([3], pa.int32(), [3], pa.int64()),
        ([2**64 - 1], pa.uint64(), [2**64 - 1], pa.decimal128(20, 0)),
        ([Decimal("0.1")], pa.decimal128(10, 1), [0.1], pa.float64()),
        ([Decimal("2.50")], pa.decimal128(10, 2), [Decimal("2.5")], pa.decimal128(5, 1)),
        ([0], pa.int64(), [-0.0], pa.float64()),
    ],
)
def test_values_that_are_equal_are_not_reported(tmp_path, lv, lt, rv, rt):
    assert _changed(tmp_path, lv, lt, rv, rt) == 0


# DuckDB's casts between DECIMAL and FLOAT/DOUBLE are not exact: CAST(0.1::DOUBLE AS
# DECIMAL(20,18)) is 0.100000000000000000, though the double is 0.1000000000000000055...
# A decimal equals a float only when the float is its nearest one and its exact value
# rounds back to the decimal at the decimal's scale.
@pytest.mark.parametrize(
    "lv, lt, rv, rt, changed",
    [
        ([Decimal("0.100000000000000000")], pa.decimal128(20, 18), [0.1], pa.float64(), 1),
        ([Decimal("0.100000000000000006")], pa.decimal128(20, 18), [0.1], pa.float64(), 0),
        ([Decimal("0.100000000")], pa.decimal128(10, 9), [0.1], pa.float32(), 1),
        ([Decimal("0.100000001")], pa.decimal128(10, 9), [0.1], pa.float32(), 0),
        ([Decimal("1.10000000")], pa.decimal128(18, 8), [1.1], pa.float32(), 1),
        ([Decimal("1.10000002")], pa.decimal128(18, 8), [1.1], pa.float32(), 0),
        ([Decimal("0.10")], pa.decimal128(4, 2), [0.1], pa.float32(), 0),
        ([Decimal("0.12345678901234567890123456789")], pa.decimal128(38, 29),
         [0.12345678901234567890123456789], pa.float64(), 1),
    ],
)
@pytest.mark.parametrize("tol", [None, 1e-30])
def test_decimal_against_float_uses_exact_digits(tmp_path, lv, lt, rv, rt, changed, tol):
    assert _changed(tmp_path, lv, lt, rv, rt, tolerance=tol) == changed


def test_hugeint_and_uhugeint_are_compared_exactly():
    import duckdb

    from lakesift.core import _same

    con = duckdb.connect()
    sql = _same(
        "CAST(170141183460469231731687303715884105727 AS HUGEINT)",
        "CAST(170141183460469231731687303715884105726 AS UHUGEINT)",
        "HUGEINT",
        "UHUGEINT",
    )
    assert con.execute(f"SELECT {sql}").fetchone()[0] is False


@pytest.mark.parametrize("value, equal", [(-(2**127), True), (2**100, True), (2**100 + 1, False)])
def test_hugeint_against_double(value, equal):
    """DuckDB 1.x casts the double -2^127 to NULL as a HUGEINT; the value is still equal."""
    import duckdb

    from lakesift.core import _same

    con = duckdb.connect()
    sql = _same(f"CAST('{value}' AS HUGEINT)", f"CAST('{value}' AS DOUBLE)", "HUGEINT", "DOUBLE")
    assert con.execute(f"SELECT {sql}").fetchone()[0] is equal


@pytest.mark.parametrize("tol", [0.0, 0.5])
def test_tolerance_does_not_hide_a_lost_digit(tmp_path, tol):
    assert _changed(tmp_path, [P53 + 1], pa.int64(), [float(P53)], pa.float64(), tolerance=tol) == 1


def test_tolerance_between_wide_integers_is_exact(tmp_path):
    big = 2**62
    assert _changed(tmp_path, [big], pa.int64(), [big + 2], pa.int64(), tolerance=1.0) == 1
    assert _changed(tmp_path, [big], pa.int64(), [big + 1], pa.int64(), tolerance=1.0) == 0
    lo, hi = -(2**63), 2**63 - 1
    assert _changed(tmp_path, [lo], pa.int64(), [hi], pa.int64(), tolerance=1.0) == 1


def test_tolerance_between_decimals_is_exact(tmp_path):
    l = [Decimal("0.30")]
    assert _changed(tmp_path, l, pa.decimal128(10, 2), [Decimal("0.60")], pa.decimal128(10, 2), tolerance=0.3) == 0
    assert _changed(tmp_path, l, pa.decimal128(10, 2), [Decimal("0.61")], pa.decimal128(10, 2), tolerance=0.3) == 1
    assert _changed(tmp_path, l, pa.decimal128(10, 2), [1], pa.int64(), tolerance=0.7) == 0
    assert _changed(tmp_path, l, pa.decimal128(10, 2), [1], pa.int64(), tolerance=0.69) == 1


def test_integer_keys_do_not_pair_with_a_rounded_double(tmp_path):
    left = pa.table({"k": pa.array([P53 + 1], pa.int64()), "v": [1]})
    right = pa.table({"k": pa.array([float(P53)], pa.float64()), "v": [1]})
    with _diff(tmp_path, left, right, key=("k",)) as res:
        s = res.summary()
        assert (s["added"], s["removed"], s["changed"]) == (1, 1, 0)


def test_equal_keys_of_different_types_still_pair(tmp_path):
    left = pa.table({"k": pa.array([P53, 7], pa.int64()), "v": [1, 2]})
    right = pa.table({"k": pa.array([float(P53), 7.0], pa.float64()), "v": [1, 3]})
    with _diff(tmp_path, left, right, key=("k",)) as res:
        s = res.summary()
        assert (s["added"], s["removed"], s["changed"]) == (0, 0, 1)


def test_duplicate_key_path_keeps_digits(tmp_path):
    left = pa.table({"k": pa.array([P53 + 1, P53 + 1], pa.int64()), "v": [1, 1]})
    right = pa.table({"k": pa.array([float(P53), float(P53)], pa.float64()), "v": [1, 1]})
    with _diff(tmp_path, left, right, key=("k",), allow_duplicates=True) as res:
        s = res.summary()
        assert (s["added"], s["removed"]) == (2, 2)


def test_duplicate_rows_compare_values_exactly(tmp_path):
    left = pa.table({"k": [1, 1], "v": pa.array([P53 + 1, P53 + 1], pa.int64())})
    right = pa.table({"k": [1, 1], "v": pa.array([float(P53), float(P53)], pa.float64())})
    with _diff(tmp_path, left, right, key=("k",), allow_duplicates=True) as res:
        s = res.summary()
        assert (s["added"], s["removed"]) == (2, 2)


def test_date_key_pairs_only_with_midnight(tmp_path):
    import datetime as dt

    left = pa.table({"k": pa.array([dt.date(2024, 1, 1), dt.date(2024, 1, 2)], pa.date32()), "v": [1, 2]})
    right = pa.table(
        {
            "k": pa.array(
                [dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2, 0, 0, 0, 1)], pa.timestamp("us")
            ),
            "v": [1, 2],
        }
    )
    with _diff(tmp_path, left, right, key=("k",)) as res:
        s = res.summary()
        assert (s["added"], s["removed"], s["changed"]) == (1, 1, 0)
        assert res.schema_changes


@pytest.mark.parametrize(
    "lv, lt, rv, rt, pairs",
    [
        ([1], pa.int64(), [Decimal("1.0")], pa.decimal128(5, 1), True),
        ([1], pa.int64(), [Decimal("1.4")], pa.decimal128(5, 1), False),
        ([1], pa.int64(), [1.0000000000000002], pa.float64(), False),
        ([2**63 + 1], pa.uint64(), [2**63 + 1], pa.decimal128(20, 0), True),
        ([2**63 + 1], pa.uint64(), [float(2**63)], pa.float64(), False),
        ([1_700_000_000_000_000], pa.timestamp("us"), [1_700_000_000_000_000_000], pa.timestamp("ns"), True),
        ([1_700_000_000_000_000], pa.timestamp("us"), [1_700_000_000_000_000_001], pa.timestamp("ns"), False),
        ([1_700_000_000_000], pa.timestamp("ms"), [1_700_000_000_000_000], pa.timestamp("us"), True),
    ],
)
def test_keys_of_different_types_pair_only_when_equal(tmp_path, lv, lt, rv, rt, pairs):
    left = pa.table({"k": pa.array(lv, lt), "v": [1]})
    right = pa.table({"k": pa.array(rv, rt), "v": [1]})
    with _diff(tmp_path, left, right, key=("k",)) as res:
        s = res.summary()
        assert (s["added"] == s["removed"] == 0) is pairs
