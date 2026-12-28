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

"""The comparison rules: when two values count as equal.

Both comparison engines take their decisions from this module: the DuckDB SQL engine
(:mod:`lakesift.core`) and the bucket engine (:mod:`lakesift.engine`). Types are DuckDB type
strings; the bucket engine maps other databases' types onto them first.

How a column pair is compared:

* ``EXACT``: the two sides have the same type. ``-0.0`` equals ``0.0``, ``NaN`` equals only
  ``NaN``, ``NULL`` equals ``NULL``, strings compare code point by code point.
* ``ROUND_TRIP``: different numeric or temporal types. Two values are equal only when each
  converts to the other's type and back unchanged.
* ``AS_TEXT``: anything else of different types. The values are compared as text.
* ``REFUSE``: a key pair whose types differ in kind (text vs number). It is an error.

``--tolerance`` applies to scalar numeric pairs and ``--ignore-case`` to scalar text pairs.
Under ``--tolerance`` two numbers are also equal when they are at most the tolerance apart,
taking each value exactly as stored and the tolerance as the decimal it is written as. Two
floats are subtracted as doubles (exact when they are within a factor 2 of each other). Exact
only up to a limit: integers and decimals are subtracted in ``DECIMAL(38, s)``, an integer or
decimal against a float in ``DECIMAL(37, s)``, ``s`` the larger scale (with the tolerance's for
a float); a value that does not fit is within tolerance only when equal by the rules above.
``NaN`` and infinities are never within tolerance of another value.

:func:`equal` is a plain Python statement of the same rules, used by the tests to check both
engines.

What the engines share: which rule applies to a pair (this module), and in DuckDB the exact
conversions between exact numbers and floats (:mod:`lakesift._sql`). What they cannot share is
how a rule is carried out: the SQL engine compares typed values inside DuckDB, while the bucket
engine compares canonical texts that each database prints alike, so it refuses pairs it cannot
print by the rule (text comparisons, a Postgres decimal against a float). The tests
``test_engine_rules.py`` and ``test_three_way_oracle.py`` check both engines against
:func:`equal`.
"""

from __future__ import annotations

import datetime as _dt
import math
import re
from decimal import ROUND_HALF_UP, Context, Decimal
from fractions import Fraction
from typing import Any

EXACT = "exact"
ROUND_TRIP = "round_trip"
AS_TEXT = "as_text"
REFUSE = "refuse"

# Families: a pair of different types is converted only inside one family.
NESTED = "nested"
NUMERIC = "numeric"
TEMPORAL = "temporal"
TEXT = "text"

_NUMERIC_HINTS = ("INT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL", "HUGEINT")
_TEXT_HINTS = ("VARCHAR", "CHAR", "TEXT", "STRING")
_TEMPORAL_HINTS = ("TIMESTAMP", "DATE", "TIME")

INT64_TYPES = frozenset(
    ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT")
)
INT128_TYPES = frozenset(("HUGEINT", "UHUGEINT"))
FLOAT_TYPES = frozenset(("FLOAT", "DOUBLE"))
DECIMAL_TYPE = re.compile(r"DECIMAL\((\d+),(\d+)\)")
TEMPORAL_SCALAR = frozenset(
    (
        "DATE",
        "TIME",
        "TIME_NS",
        "TIME WITH TIME ZONE",
        "TIMESTAMP",
        "TIMESTAMP_S",
        "TIMESTAMP_MS",
        "TIMESTAMP_NS",
        "TIMESTAMP WITH TIME ZONE",
    )
)

_INT_RANGE = {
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


def _has(t: str, hints: tuple[str, ...]) -> bool:
    return any(h in t for h in hints)


def family(t: str) -> str:
    """The family of a DuckDB type string (case and parameters ignored)."""
    u = t.upper()
    if "[]" in u or u.startswith(("STRUCT", "MAP", "UNION")):
        return NESTED
    if "INTERVAL" in u:  # before the numeric check: "INTERVAL" contains "INT"
        return "INTERVAL"
    if _has(u, _TEMPORAL_HINTS):
        return TEMPORAL
    if _has(u, _NUMERIC_HINTS):
        return NUMERIC
    if _has(u, _TEXT_HINTS):
        return TEXT
    return u  # anything else is only comparable to its own type


def num_kind(t: str) -> str | None:
    """'int64', 'int128', 'decimal' or 'float' for a scalar numeric type, else None."""
    u = t.upper()
    if u in INT64_TYPES:
        return "int64"
    if u in INT128_TYPES:
        return "int128"
    if u in FLOAT_TYPES:
        return "float"
    if DECIMAL_TYPE.fullmatch(u):
        return "decimal"
    return None


def decimal_scale(t: str) -> int | None:
    m = DECIMAL_TYPE.fullmatch(t.upper())
    return int(m.group(2)) if m else None


def castable(t: str) -> bool:
    """Scalar types whose values convert into one another with TRY_CAST."""
    return num_kind(t) is not None or t.upper() in TEMPORAL_SCALAR


def value_rule(ltype: str, rtype: str) -> str:
    """How values of a column pair are compared: EXACT, ROUND_TRIP or AS_TEXT."""
    if ltype == rtype:
        return EXACT
    if family(ltype) == family(rtype) and castable(ltype) and castable(rtype):
        return ROUND_TRIP
    return AS_TEXT


def key_rule(ltype: str, rtype: str) -> str:
    """Like :func:`value_rule`, but a pair from different families is REFUSE: a key compared
    as text would pair '01' with 1."""
    if family(ltype) != family(rtype):
        return REFUSE
    return value_rule(ltype, rtype)


def is_nested(t: str) -> bool:
    return family(t) == NESTED


def tolerance_applies(ltype: str, rtype: str) -> bool:
    """``--tolerance`` covers scalar numeric pairs only (never LIST/STRUCT/MAP)."""
    return num_kind(ltype) is not None and num_kind(rtype) is not None


def ignore_case_applies(ltype: str, rtype: str) -> bool:
    """``--ignore-case`` covers scalar text pairs only (never LIST/STRUCT/MAP)."""
    return family(ltype) == TEXT and family(rtype) == TEXT


# ---------------------------------------------------------------------------------------------
# Plain Python statement of the rules (the tests' reference answer)

_CTX = Context(prec=400)
_EPOCH = _dt.datetime(1970, 1, 1)
_EPOCH_DATE = _dt.date(1970, 1, 1)


class NotModelled(ValueError):
    """:func:`equal` has no Python model for this pair (text forms, nested values)."""


def _number(v: Any, t: str):
    """A number as an exact Fraction; 'nan', 'inf' or '-inf' for the special floats."""
    if isinstance(v, float):
        if math.isnan(v):
            return "nan"
        if math.isinf(v):
            return "inf" if v > 0 else "-inf"
        return Fraction(v)
    if isinstance(v, Decimal):
        return Fraction(v)
    return Fraction(int(v))


def nearest_float32(q: Fraction) -> float | None:
    """The 32-bit float nearest to ``q`` (ties to even), as a Python float; None when out of
    range."""
    if q == 0:
        return 0.0
    sign, a = (-1, -q) if q < 0 else (1, q)
    e = a.numerator.bit_length() - a.denominator.bit_length()
    if Fraction(2) ** e > a:
        e -= 1
    e = max(e, -126)  # subnormals share the smallest exponent
    step = Fraction(2) ** (e - 23)
    m = a / step
    r = math.floor(m)
    if m - r > Fraction(1, 2) or (m - r == Fraction(1, 2) and r % 2):
        r += 1
    v = r * step
    if v > (2 - Fraction(2) ** -23) * Fraction(2) ** 127:
        return None
    return sign * float(v)


def to_float(v: Any, float_type: str) -> float | None:
    """``TRY_CAST(v AS float_type)`` of an exact number: the nearest double or 32-bit float."""
    if float_type.upper() == "FLOAT":
        return nearest_float32(Fraction(v) if not isinstance(v, float) else Fraction(v))
    if isinstance(v, Decimal):
        return float(v)  # correctly rounded
    return float(int(v))


def from_float(d: float, t: str):
    """``TRY_CAST(d AS t)`` for a finite float; None when it does not fit."""
    u = t.upper()
    if u in _INT_RANGE:
        lo, hi = _INT_RANGE[u]
        r = round(d)  # half to even
        return r if lo <= r <= hi else None
    m = DECIMAL_TYPE.fullmatch(u)
    if m:
        p, s = int(m.group(1)), int(m.group(2))
        # half away from zero, as DuckDB rounds a number's exact digits into a DECIMAL
        q = Decimal(d).quantize(Decimal(1).scaleb(-s), rounding=ROUND_HALF_UP, context=_CTX)
        return q if abs(q) < Decimal(10) ** (p - s) else None
    raise NotModelled(t)


def _instant_ns(v: Any, t: str) -> int:
    """A date or timestamp as nanoseconds since the epoch (UTC for a naive value)."""
    u = t.upper()
    if u == "TIMESTAMP_NS":
        return int(v)
    if u == "DATE":
        return (v - _EPOCH_DATE).days * 86_400 * 10**9
    if isinstance(v, _dt.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(_dt.timezone.utc).replace(tzinfo=None)
        delta = v - _EPOCH
        return ((delta.days * 86_400 + delta.seconds) * 10**6 + delta.microseconds) * 1000
    raise NotModelled(t)


def _time_of_day(t: str) -> bool:
    u = t.upper()
    return u.startswith("TIME") and not u.startswith("TIMESTAMP")


def equal(a: Any, b: Any, ltype: str, rtype: str) -> bool:
    """Whether value ``a`` (type ``ltype``) equals ``b`` (type ``rtype``) under the rules.

    Values are Python values: int, Decimal, float, str, bool, bytes, uuid.UUID, datetime.date,
    datetime.datetime (aware for TIMESTAMP WITH TIME ZONE) and an int of nanoseconds since the
    epoch for TIMESTAMP_NS. Covers scalar types whose rule is EXACT or ROUND_TRIP and that are
    numbers, dates, timestamps or compared by Python ``==``; raises NotModelled otherwise.
    """
    rule = value_rule(ltype, rtype)
    if a is None or b is None:
        return a is None and b is None
    if family(ltype) == NESTED or family(rtype) == NESTED:
        raise NotModelled("nested")
    if rule == AS_TEXT:
        raise NotModelled("as text")
    ka, kb = num_kind(ltype), num_kind(rtype)
    if ka and kb:
        na, nb = _number(a, ltype), _number(b, rtype)
        if isinstance(na, str) or isinstance(nb, str):
            return na == nb
        if rule == EXACT or (ka != "float" and kb != "float") or ka == kb == "float":
            return na == nb
        # one exact number, one double: the double is CAST(x AS DOUBLE) and rounds back to x
        x, xt, d, ft = (a, ltype, b, rtype) if kb == "float" else (b, rtype, a, ltype)
        if to_float(x, ft) != d:
            return False
        back = from_float(d, xt)
        return back is not None and Fraction(back) == Fraction(x)
    if family(ltype) == TEMPORAL and family(rtype) == TEMPORAL:
        if _time_of_day(ltype) or _time_of_day(rtype):
            if rule != EXACT:
                raise NotModelled("time of day")
            return a == b
        return _instant_ns(a, ltype) == _instant_ns(b, rtype)
    if rule == EXACT:
        return a == b
    raise NotModelled(f"{ltype} vs {rtype}")
