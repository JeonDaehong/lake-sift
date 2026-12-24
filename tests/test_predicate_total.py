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

"""The cell predicate is TRUE or FALSE for every input, and never raises.

A NULL from the predicate would drop the row from WHERE and call a difference equal; an
overflow would end the whole comparison. Checked for every pair of numeric types, and every
pair of temporal types, at their boundary values, with NULL and several tolerances.
"""

from __future__ import annotations

import itertools
from decimal import Decimal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff
from lakesift.core import _diff_pred, _same

INTS = {
    "TINYINT": (-(2**7), 2**7 - 1),
    "SMALLINT": (-(2**15), 2**15 - 1),
    "INTEGER": (-(2**31), 2**31 - 1),
    "BIGINT": (-(2**63), 2**63 - 1),
    "HUGEINT": (-(2**127), 2**127 - 1),
    "UTINYINT": (0, 2**8 - 1),
    "USMALLINT": (0, 2**16 - 1),
    "UINTEGER": (0, 2**32 - 1),
    "UBIGINT": (0, 2**64 - 1),
    "UHUGEINT": (0, 2**128 - 1),
}
DECIMALS = [(4, 1), (18, 3), (38, 0), (38, 20), (38, 38)]


def _numeric_values() -> dict[str, list[str]]:
    out = {t: [str(lo), str(hi), "0", "1"] for t, (lo, hi) in INTS.items()}
    for t in ("FLOAT", "DOUBLE"):
        big = "3.4e38" if t == "FLOAT" else "1.7976931348623157e308"
        out[t] = ["nan", "inf", "-inf", "-0.0", big, "-" + big, "1.5", "9007199254740993"]
    for p, s in DECIMALS:
        top = "9" * (p - s) + ("." + "9" * s if s else "")
        top = top if not top.startswith(".") else "0" + top
        out[f"DECIMAL({p},{s})"] = [top, "-" + top, "0", "1" if p - s > 0 else "0.5"]
    return out


TEMPORAL = {
    "DATE": ["0001-01-01", "9999-12-31", "1500-01-01"],
    "TIME": ["00:00:00", "23:59:59.999999"],
    "TIME_NS": ["00:00:00.000000001", "23:59:59.999999999"],
    "TIME WITH TIME ZONE": ["00:00:00+00", "23:59:59+15"],
    "TIMESTAMP": ["0001-01-01 00:00:00", "9999-12-31 23:59:59.999999", "1500-01-01 00:00:00"],
    "TIMESTAMP_S": ["0001-01-01 00:00:00", "9999-12-31 23:59:59"],
    "TIMESTAMP_MS": ["0001-01-01 00:00:00", "9999-12-31 23:59:59.999"],
    "TIMESTAMP_NS": ["1677-09-22 00:12:44", "2262-04-11 23:47:16.854775"],
    "TIMESTAMP WITH TIME ZONE": ["0001-01-01 00:00:00+00", "9999-12-31 23:59:59+00"],
}


def _check_pairs(values: dict[str, list[str]], tolerances):
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    bad = []
    for lt, rt in itertools.product(values, repeat=2):
        lvals = ", ".join(f"(CAST('{v}' AS {lt}))" for v in values[lt]) + f", (CAST(NULL AS {lt}))"
        rvals = ", ".join(f"(CAST('{v}' AS {rt}))" for v in values[rt]) + f", (CAST(NULL AS {rt}))"
        src = f"(VALUES {lvals}) l(v), (VALUES {rvals}) r(v)"
        for tol in tolerances:
            pred = _diff_pred("v", lt, tolerance=tol, ignore_case=False, rtype=rt)
            same = _same("l.v", "r.v", lt, rt)
            try:
                rows = con.execute(f"SELECT ({pred}), ({same}) FROM {src}").fetchall()
            except duckdb.Error as exc:
                bad.append((lt, rt, tol, str(exc)[:100]))
                continue
            if any(x is None for row in rows for x in row):
                bad.append((lt, rt, tol, "NULL"))
    return bad


def test_numeric_pairs_are_total():
    assert _check_pairs(_numeric_values(), [None, 0.0, 0.5, 1e30]) == []


def test_temporal_pairs_are_total():
    assert _check_pairs(TEMPORAL, [None]) == []


def _changed(tmp_path, lv, lt, rv, rt, tol):
    pq.write_table(pa.table({"id": [1], "v": pa.array([lv], lt)}), tmp_path / "l.parquet")
    pq.write_table(pa.table({"id": [1], "v": pa.array([rv], rt)}), tmp_path / "r.parquet")
    with diff(
        ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet"),
        key=["id"], tolerance=tol,
    ) as res:
        return res.summary()["changed"]


NINES = Decimal("9" * 38)
NEG_NINES = Decimal("-" + "9" * 38)  # unary minus would round to 28 digits
NINES_LESS_1 = Decimal("9" * 37 + "8")


def test_overflowing_cast_is_a_change(tmp_path):
    assert _changed(tmp_path, NINES, pa.decimal128(38, 0), Decimal("1.5"), pa.decimal128(38, 20), 0.01) == 1


def test_bound_wider_than_the_decimal_context(tmp_path):
    assert _changed(tmp_path, 10**12, pa.int64(), Decimal("1.5"), pa.decimal128(38, 30), 0.01) == 1


@pytest.mark.parametrize("tol, changed", [(1.0, 1), (1e30, 1), (1e40, 0)])
def test_opposite_extremes_do_not_overflow(tmp_path, tol, changed):
    assert _changed(tmp_path, NINES, pa.decimal128(38, 0), NEG_NINES, pa.decimal128(38, 0), tol) == changed


def test_extremes_of_one_sign_within_tolerance(tmp_path):
    assert _changed(tmp_path, NINES, pa.decimal128(38, 0), NINES_LESS_1, pa.decimal128(38, 0), 1.0) == 0
