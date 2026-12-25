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

"""--tolerance between an integer or decimal and a float uses exact values.

|x - f| <= tolerance is worked out on the stored values (the float's exact binary value) and
the tolerance as written, and checked against Python fractions. Without --tolerance the strict
rule stays: DECIMAL(38,18) 123.45 differs from the double 123.45 (0.1000...0028 apart).
"""

from __future__ import annotations

import math
import os
import random
import struct
from decimal import Decimal
from fractions import Fraction

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff, rules
from lakesift.core import _diff_pred

SEEDS = int(os.environ.get("LAKESIFT_TOLERANCE_SEEDS", "20"))
P53 = 2**53


def f32(v: float) -> float:
    return struct.unpack("f", struct.pack("f", v))[0]


def _changed(tmp_path, lv, lt, rv, rt, tol):
    pq.write_table(pa.table({"id": [1], "v": pa.array([lv], lt)}), tmp_path / "l.parquet")
    pq.write_table(pa.table({"id": [1], "v": pa.array([rv], rt)}), tmp_path / "r.parquet")
    with diff(ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet"),
              key=["id"], tolerance=tol) as res:
        return res.summary()["changed"]


@pytest.mark.parametrize("tol, changed", [(None, 1), (0.0, 1), (1e-15, 1), (1e-13, 0),
                                          (1e-6, 0), (0.01, 0)])
def test_decimal_38_18_against_double(tmp_path, tol, changed):
    # the double 123.45 is 123.4500000000000028421709... : 2.8e-15 away
    assert _changed(tmp_path, Decimal("123.45"), pa.decimal128(38, 18), 123.45, pa.float64(),
                    tol) == changed


@pytest.mark.parametrize("lv, lt, rv, rt", [
    (P53 + 1, pa.int64(), float(P53), pa.float64()),
    (2**64 - 1, pa.uint64(), float(2**64), pa.float64()),
    (Decimal(P53 + 1), pa.decimal128(38, 0), float(P53), pa.float64()),
    (Decimal(P53 + 1), pa.decimal128(38, 2), float(P53), pa.float64()),
    (2**24 + 1, pa.int64(), float(2**24), pa.float32()),
])
@pytest.mark.parametrize("tol, changed", [(0.0, 1), (0.5, 1), (0.999, 1), (1.0, 0), (2.0, 0)])
def test_a_lost_digit_counts_in_full(tmp_path, lv, lt, rv, rt, tol, changed):
    """Each pair is exactly 1 apart: within a tolerance of 1, never within 0.5."""
    assert _changed(tmp_path, lv, lt, rv, rt, tol) == changed


EXACT_TYPES = ["BIGINT", "UBIGINT", "HUGEINT", "DECIMAL(38,18)", "DECIMAL(18,3)", "DECIMAL(10,0)",
               "DECIMAL(38,2)"]
FLOAT_TYPES = ["DOUBLE", "FLOAT"]
TOLERANCES = [0.0, 1e-9, 1e-6, 0.01, 0.1, 0.5, 1.0, 3.0, 1000.0]


def _rand_exact(rng: random.Random, t: str):
    scale = rules.decimal_scale(t)
    if scale is None:
        lo = 0 if t.startswith("U") else -(2**62)
        mag = rng.choice([10, 1000, 2**24, P53, 2**62])
        return rng.randint(max(lo, -mag), mag)
    precision = int(t[t.index("(") + 1:t.index(",")])
    units = rng.randint(-(10**precision) + 1, 10**precision - 1) // 10 ** rng.randint(0, precision - 1)
    return Decimal(units).scaleb(-scale)


def _float_near(rng: random.Random, x, tol: float, ft: str) -> float:
    to_f = f32 if ft == "FLOAT" else float
    tol_q = Fraction(Decimal(repr(tol)))
    base = Fraction(x) + rng.choice([0, tol_q, -tol_q])
    f = to_f(float(base))
    for _ in range(rng.randint(0, 2)):
        f = to_f(math.nextafter(f, rng.choice([math.inf, -math.inf])))
    return f


def _literal(v, t: str) -> str:
    if isinstance(v, float):
        return f"CAST('{repr(v)}' AS {t})"
    return f"CAST('{v:f}' AS {t})" if isinstance(v, Decimal) else f"CAST('{v}' AS {t})"


def _expected(x, xt, f, ft, tol) -> bool:
    """changed? by the rules: not equal, and not |x - f| <= tol on exact values."""
    if rules.equal(x, f, xt, ft):
        return False
    if not math.isfinite(f):
        return True
    return abs(Fraction(x) - Fraction(f)) > Fraction(Decimal(repr(tol)))


def _fits(x, f, xt, tol) -> bool:
    """Values the exact check can hold: DECIMAL(37, S), S the larger scale of x and tol."""
    s = max(rules.decimal_scale(xt) or 0, max(0, -Decimal(repr(tol)).normalize().as_tuple().exponent))
    top = Fraction(10) ** (37 - s)
    return s <= 36 and abs(Fraction(x)) < top and (not math.isfinite(f) or abs(Fraction(f)) < top)


@pytest.mark.parametrize("seed", range(SEEDS))
def test_tolerance_matches_fractions(seed):
    rng = random.Random(seed)
    con = duckdb.connect()
    bad = []
    for xt in EXACT_TYPES:
        for ft in FLOAT_TYPES:
            tol = rng.choice(TOLERANCES)
            rows = []
            for _ in range(40):
                x = _rand_exact(rng, xt)
                f = rng.choice([_float_near(rng, x, tol, ft), _float_near(rng, x, 0.0, ft),
                                rng.choice([math.nan, math.inf, -0.0])])
                if _fits(x, f, xt, tol):
                    rows.append((x, f))
            for lt, rt, swap in ((xt, ft, False), (ft, xt, True)):
                if not rows:
                    continue
                pred = _diff_pred("v", lt, tolerance=tol, ignore_case=False, rtype=rt)
                pairs = [(f, x) if swap else (x, f) for x, f in rows]
                body = " UNION ALL ".join(
                    f"SELECT {i} AS i, {_literal(lv, lt)} AS lv, {_literal(rv, rt)} AS rv"
                    for i, (lv, rv) in enumerate(pairs))
                pred = pred.replace('l."v"', "t.lv").replace('r."v"', "t.rv")
                got = dict(con.execute(f"SELECT i, {pred} FROM ({body}) t").fetchall())
                for i, (x, f) in enumerate(rows):
                    if got[i] != _expected(x, xt, f, ft, tol):
                        bad.append((lt, rt, tol, str(pairs[i][0]), repr(pairs[i][1]), got[i]))
    assert bad == []


@pytest.mark.parametrize("x, xt", [(2**127 - 1, "HUGEINT"), (Decimal("1.5"), "DECIMAL(38,37)")])
def test_values_the_check_cannot_hold_count_only_when_equal(x, xt):
    """HUGEINT above 10^37, or a scale above 36: within tolerance only when exactly equal, never
    NULL or an error."""
    con = duckdb.connect()
    pred = _diff_pred("v", xt, tolerance=1e30, ignore_case=False, rtype="DOUBLE")
    got = con.execute(f"SELECT {pred} FROM (SELECT {_literal(x, xt)} AS v) l, "
                      f"(SELECT CAST(0 AS DOUBLE) AS v) r").fetchall()[0][0]
    assert got is True
