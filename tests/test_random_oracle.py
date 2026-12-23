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

"""Random tables checked against a plain Python comparison.

Each seed builds a pair of synthetic tables full of awkward values (NaN, -0.0, NULL, empty
strings, dates before 1582, nanosecond timestamps, integers next to 2**53 against doubles,
UBIGINT above 2**63, NFC/NFD spellings of one word) and compares lake-sift's result with an
answer worked out in Python without DuckDB. CI runs a few seeds; for more, set
LAKESIFT_ORACLE_SEEDS (e.g. 2000).
"""

from __future__ import annotations

import datetime as dt
import math
import os
import random
import unicodedata
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff

SEEDS = int(os.environ.get("LAKESIFT_ORACLE_SEEDS", "25"))
P53 = 2**53
NS = 1_700_000_000_000_000_000
CAFE = "caf\u00e9"

# column -> (left type, right type, pool of values for the left side)
COLUMNS = {
    "f": (pa.float64(), pa.float64(), [0.0, -0.0, math.nan, math.inf, -math.inf, 1.5, None, float(P53)]),
    "i_f": (pa.int64(), pa.float64(), [P53 - 1, P53, P53 + 1, P53 + 2, -(P53 + 1), 0, None, 3]),
    "u": (pa.uint64(), pa.uint64(), [2**63, 2**63 + 1, 2**64 - 1, 0, None, 7]),
    "s": (pa.string(), pa.string(), ["", None, CAFE, unicodedata.normalize("NFD", CAFE), "a", "A"]),
    "d": (
        pa.date32(),
        pa.date32(),
        [dt.date(1500, 1, 1), dt.date(1500, 1, 10), dt.date(1582, 10, 4), dt.date(1582, 10, 15),
         dt.date(1, 1, 1), dt.date(9999, 12, 31), None],
    ),
    "t": (pa.timestamp("ns"), pa.timestamp("ns"), [NS, NS + 1, NS - 1, NS + 1000, None]),
    "tz": (pa.timestamp("ns", tz="UTC"), pa.timestamp("ns", tz="UTC"), [NS, NS + 1, NS + 999, None]),
    "dec": (
        pa.decimal128(38, 10),
        pa.decimal128(38, 10),
        [Decimal("0.1"), Decimal("0.1000000001"), Decimal("-0"), Decimal("12345678901234567890.5"), None],
    ),
    "l": (
        pa.list_(pa.float64()),
        pa.list_(pa.float64()),
        [[0.0], [-0.0], [math.nan], [1.0, None], [], None],
    ),
}


def _right_value(rng: random.Random, col: str, left):
    """A value for the right side: often the left one (or its float), sometimes another."""
    _, _, pool = COLUMNS[col]
    if col == "i_f":
        if rng.random() < 0.6:
            return None if left is None else float(left)
        return rng.choice([float(P53), float(P53 + 2), math.nan, -0.0, 3.0, None])
    if rng.random() < 0.6:
        return left
    return rng.choice(pool)


def _float_eq(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    if isinstance(b, float) and math.isnan(b) or isinstance(a, float) and math.isnan(a):
        return False
    return a == b  # Python compares int with float exactly; -0.0 == 0.0


def _equal(col: str, a, b) -> bool:
    if col in ("f", "i_f"):
        return _float_eq(a, b)
    if col == "l":
        if a is None or b is None:
            return a is None and b is None
        return len(a) == len(b) and all(_float_eq(x, y) for x, y in zip(a, b))
    return a == b


def _tables(seed: int):
    rng = random.Random(seed)
    n = rng.randint(1, 30)
    ids = rng.sample(range(1000), n + 10)
    left = {i: {c: rng.choice(COLUMNS[c][2]) for c in COLUMNS} for i in ids[:n]}
    right = {}
    for i, row in left.items():
        if rng.random() < 0.1:
            continue  # removed
        right[i] = {c: _right_value(rng, c, v) for c, v in row.items()}
    for i in ids[n:]:
        if rng.random() < 0.3:
            right[i] = {c: rng.choice(COLUMNS[c][2]) if c != "i_f" else _right_value(rng, c, None)
                        for c in COLUMNS}
    return left, right


def _arrow(rows: dict, side: int) -> pa.Table:
    cols = {"id": pa.array(list(rows), pa.int64())}
    for c, types in COLUMNS.items():
        cols[c] = pa.array([r[c] for r in rows.values()], types[side])
    return pa.table(cols)


def _expected(left: dict, right: dict):
    removed = sorted(set(left) - set(right))
    added = sorted(set(right) - set(left))
    cells = {
        (i, c)
        for i in set(left) & set(right)
        for c in COLUMNS
        if not _equal(c, left[i][c], right[i][c])
    }
    return added, removed, cells


def _actual(tmp_path, left_t: pa.Table, right_t: pa.Table, key="id"):
    pq.write_table(left_t, tmp_path / "l.parquet")
    pq.write_table(right_t, tmp_path / "r.parquet")
    with diff(ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet"), key=[key]) as res:
        added = sorted(r[key] for r in res.added)
        removed = sorted(r[key] for r in res.removed)
        cells = {(c.key[key], c.column) for c in res.changed_cells}
    return added, removed, cells


@pytest.mark.parametrize("seed", range(SEEDS))
def test_random_tables_match_python(tmp_path, seed):
    left, right = _tables(seed)
    exp_added, exp_removed, exp_cells = _expected(left, right)
    added, removed, cells = _actual(tmp_path, _arrow(left, 0), _arrow(right, 1))
    assert exp_cells - cells == set(), "reported equal, but the values differ"
    assert cells - exp_cells == set(), "reported changed, but the values are equal"
    assert (added, removed) == (exp_added, exp_removed)


@pytest.mark.parametrize("seed", range(SEEDS))
def test_random_mixed_type_keys_match_python(tmp_path, seed):
    """Integer keys on the left, double keys on the right, all next to 2**53."""
    rng = random.Random(10_000 + seed)
    pool = [P53 + d for d in range(-3, 4)] + [-(P53 + 1), 0, 5]
    lkeys = rng.sample(pool, rng.randint(1, len(pool)))
    rkeys = list({float(k) for k in rng.sample(pool, rng.randint(1, len(pool)))})
    lv = {k: rng.randint(0, 2) for k in lkeys}
    rv = {k: rng.randint(0, 2) for k in rkeys}
    left_t = pa.table({"k": pa.array(lkeys, pa.int64()), "v": list(lv.values())})
    right_t = pa.table({"k": pa.array(rkeys, pa.float64()), "v": list(rv.values())})

    pairs = {(a, b) for a in lkeys for b in rkeys if a == b}  # exact int/float comparison
    exp_removed = sorted(a for a in lkeys if not any(a == b for b in rkeys))
    exp_added = sorted(b for b in rkeys if not any(a == b for a in lkeys))
    exp_cells = {(a, "v") for a, b in pairs if lv[a] != rv[b]}

    added, removed, cells = _actual(tmp_path, left_t, right_t, key="k")
    assert (added, removed) == (exp_added, exp_removed)
    assert cells == exp_cells


TOLERANCES = [0.0, 0.01, 0.5, 1.0, 1e18, 1e30, 1e40]


def _rand_decimal(rng: random.Random, scale: int) -> Decimal:
    digits = 38 - scale
    kind = rng.random()
    if kind < 0.2:
        intpart = "9" * digits
    elif kind < 0.4:
        intpart = "0"
    else:
        intpart = str(rng.randrange(10 ** rng.randint(1, max(digits, 1))))[:max(digits, 1)]
    frac = "".join(rng.choice("09123") for _ in range(scale))
    sign = "-" if rng.random() < 0.4 else ""
    return Decimal(f"{sign}{intpart}.{frac}" if scale else f"{sign}{intpart}")


def _within_rule(a: Decimal, b: Decimal, scale: int, tol: float) -> bool:
    """The documented rule, worked out with Python decimals."""
    import decimal

    with decimal.localcontext() as ctx:
        ctx.prec = 200
        ulp = Decimal(1).scaleb(-scale)
        top = Decimal(10) ** (38 - scale) - ulp
        if abs(a) > top or abs(b) > top:
            return False  # does not fit DECIMAL(38, scale): never within
        t = Decimal(repr(tol))
        if t >= 2 * top:
            return True
        bound = min(t, top).quantize(ulp, rounding=decimal.ROUND_FLOOR)
        return abs(a - b) <= bound


@pytest.mark.parametrize("seed", range(SEEDS))
def test_random_wide_decimals_with_tolerance(tmp_path, seed):
    """DECIMAL(38, s) with a different scale on each side, under --tolerance."""
    import decimal

    rng = random.Random(20_000 + seed)
    s1, s2 = rng.sample([0, 2, 10, 20, 30, 37], 2)
    tol = rng.choice(TOLERANCES)
    n = rng.randint(1, 20)
    lv, rv = [], []
    for _ in range(n):
        a = _rand_decimal(rng, s1)
        r = rng.random()
        if r < 0.15:
            b = None
        elif r < 0.5:
            with decimal.localcontext() as ctx:
                ctx.prec = 200
                b = a.quantize(Decimal(1).scaleb(-s2), rounding=decimal.ROUND_DOWN)
                b += rng.choice([0, 1, -1, 50, -50]) * Decimal(1).scaleb(-s2)
            if len(b.as_tuple().digits) > 38 or b.adjusted() >= 38 - s2:
                b = _rand_decimal(rng, s2)
        else:
            b = _rand_decimal(rng, s2)
        lv.append(None if rng.random() < 0.1 else a)
        rv.append(b)
    ids = list(range(n))
    left_t = pa.table({"id": ids, "v": pa.array(lv, pa.decimal128(38, s1))})
    right_t = pa.table({"id": ids, "v": pa.array(rv, pa.decimal128(38, s2))})

    scale = max(s1, s2)
    exp = set()
    for i, (a, b) in enumerate(zip(lv, rv)):
        if a is None or b is None:
            if not (a is None and b is None):
                exp.add((i, "v"))
            continue
        if a == b:
            continue
        if not _within_rule(a, b, scale, tol):
            exp.add((i, "v"))
        else:
            assert abs(a - b) <= Decimal(repr(tol))  # the rule never calls a difference equal

    pq.write_table(left_t, tmp_path / "l.parquet")
    pq.write_table(right_t, tmp_path / "r.parquet")
    with diff(
        ParquetSource(tmp_path / "l.parquet"), ParquetSource(tmp_path / "r.parquet"),
        key=["id"], tolerance=tol,
    ) as res:
        cells = {(c.key["id"], c.column) for c in res.changed_cells}
        assert res.summary()["changed_cells"] == len(cells)
    assert exp - cells == set(), "reported equal, but the values differ"
    assert cells - exp == set(), "reported changed, but the values are within tolerance"
