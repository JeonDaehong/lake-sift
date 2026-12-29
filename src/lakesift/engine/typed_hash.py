"""Row fingerprints for two DuckDB sides whose column types differ, without printing every value.

The md5 fingerprint prints each value as canonical text. Inside one DuckDB process that is not
needed: both columns of a pair can be brought to one common form and given to ``hash()`` as typed
values. :func:`pair_args` returns that form for each side, as a list of SQL expressions, so that

    two values are equal by :mod:`lakesift.rules`  <=>  their lists are equal, item by item

(items compared as DuckDB does: NULL like NULL, NaN like NaN, 0.0 like -0.0). The lists have the
same length and types on both sides. A pair with no typed form here uses the canonical text of
:mod:`lakesift.engine.normalize` for that column only. ``tests/test_typed_hash.py`` checks the
equivalence on random and awkward values.
"""

from __future__ import annotations

from decimal import ROUND_FLOOR, Context, Decimal
from fractions import Fraction

from lakesift import rules
from lakesift._sql import _digits, exact_to_float

from . import normalize as n
from .dialects import DuckDBDialect

_INT_DIGITS = {"TINYINT": 3, "UTINYINT": 3, "SMALLINT": 5, "USMALLINT": 5, "INTEGER": 10,
               "UINTEGER": 10, "BIGINT": 19, "UBIGINT": 20, "HUGEINT": 39, "UHUGEINT": 39}
# microseconds whose count of nanoseconds fits a signed 64-bit integer
_MAX_US_AS_NS = (2**63 - 1) // 1000


def _digits_scale(t: str) -> tuple[int, int]:
    """Digits before and after the decimal point of an integer or decimal type."""
    m = rules.DECIMAL_TYPE.fullmatch(t)
    if m:
        return int(m.group(1)) - int(m.group(2)), int(m.group(2))
    return _INT_DIGITS[t], 0


def _double(v: float) -> str:
    """A DOUBLE literal. A bare 0.0004 is a DECIMAL, and DuckDB's cast of one is not exact."""
    return f"CAST('{float(v)!r}' AS DOUBLE)"


def _exact_pair(lt: str, rt: str):
    """Integers and decimals: one type that holds every value of both."""
    if n.fits_int64(lt) and n.fits_int64(rt):
        return lambda c: f"CAST({c} AS BIGINT)"
    (li, ls), (ri, rs) = _digits_scale(lt), _digits_scale(rt)
    whole, scale = max(li, ri), max(ls, rs)
    if scale == 0 and not (rules.DECIMAL_TYPE.fullmatch(lt) or rules.DECIMAL_TYPE.fullmatch(rt)):
        return lambda c: f"CAST({c} AS VARCHAR)"
    if whole + scale > 38:
        return None
    common = f"DECIMAL({whole + scale},{scale})"
    if whole + scale <= 18:
        return lambda c: f"CAST({c} AS {common})"
    # hash() is not safe on a 128-bit value (DuckDBDialect.native_hash)
    return lambda c: f"CAST(CAST({c} AS {common}) AS VARCHAR)"


def _exact_and_float(d: DuckDBDialect, x: str, exact_type: str, f: str,
                     float_type: str) -> tuple[list[str], list[str]]:
    """An integer or decimal ``x`` against a float ``f``.

    By the rules x equals f iff f is the float nearest to x and f rounded to x's scale is x.

    Small x, less than 2^51 units of the last place (2^22 for FLOAT): neighbours are then far
    apart for the float's precision, so rounding back always gives x, and x equals f iff
    nearest(x) = f. The form is that float. nearest() keeps the order and separates such x, so
    |x| < limit iff |nearest(x)| < nearest(limit): both sides agree on which values are small.

    Other x: the form is x's text. The float side prints f rounded to x's scale, which is the
    only x it can equal, and checks that f is the float nearest to that text. So only one side
    converts, once.

    Items: the float (small values), the text (others), and a flag: FALSE for small values, TRUE
    for NULL and for others, except a float that is not the nearest one to its text (FALSE next
    to a text, or next to no text at all, which no exact number has).
    """
    scale = rules.decimal_scale(exact_type) or 0
    units = 2**22 if float_type == "FLOAT" else 2**51
    fd = f"CAST({f} AS DOUBLE)"
    digits = _digits_scale(exact_type)
    if 10 ** sum(digits) <= units:  # every value of the type is small
        near = f"CAST({x} AS {float_type})" if not scale else exact_to_float(x, float_type)
        return [f"CAST({near} AS DOUBLE)"], [fd]
    if scale:
        limit = Decimal(units).scaleb(-scale).quantize(
            Decimal(1).scaleb(-scale), rounding=ROUND_FLOOR, context=Context(prec=200))
        x_small = f"abs({x}) < CAST('{limit:f}' AS DECIMAL(38,{scale}))"
        # as the float side sees it: the limit's own nearest float
        near_limit = (rules.nearest_float32(Fraction(limit)) if float_type == "FLOAT"
                      else float(limit))
        near = exact_to_float(x, float_type)
        # printf rounds f's exact value correctly, half to even; a DECIMAL rounds a half away
        # from zero. They differ only when f lies exactly between two values of the scale.
        half = f"abs(({fd} * {_double(2 ** (scale + 1))}) % 2) = 1"
        tie = f"TRY_CAST(printf('%.{_digits(scale)}f', {fd}) AS {exact_type})"
        text = (f"CASE WHEN {half} THEN {d.decimal_text(tie, exact_type)} "
                f"ELSE printf('%.{scale}f', {fd}) END")
    else:
        # abs() of the smallest HUGEINT fails, so integers are tested as doubles; at half the
        # limit every conversion here is exact. A float that is not whole equals no integer, and
        # the check of the text finds that, whichever way printf rounded it.
        near_limit = units / 2
        x_small = f"abs(CAST({x} AS DOUBLE)) < {_double(near_limit)}"
        near = f"CAST({x} AS {float_type})"
        text = f"printf('%.0f', {fd})"
    f_small = f"abs({fd}) < {_double(near_limit)}"
    exact_text = d.decimal_text(x, exact_type) if scale else d.to_text(x)
    left = [f"CASE WHEN {x_small} THEN CAST({near} AS DOUBLE) END",
            f"CASE WHEN {x_small} THEN NULL ELSE {exact_text} END",
            f"coalesce(NOT ({x_small}), TRUE)"]
    # The text appears twice, both times outside CASE, so DuckDB computes it once.
    shown = f"(CASE WHEN {f} IS NULL OR {f_small} THEN NULL ELSE {text} END)"
    right = [f"CASE WHEN {f_small} THEN {fd} END", shown,
             f"coalesce(TRY_CAST({shown} AS {float_type}) = {f}, {f} IS NULL)"]
    return left, right


def _temporal(d: DuckDBDialect, c: str, family: str, ns: bool) -> list[str]:
    """Dates and timestamps: the count of micro- or nanoseconds since the epoch. A value outside
    the range of the finer type (it equals no value there) and an infinite one keep their text
    as a second item."""
    if family == n.TS_NS:
        return [f"CASE WHEN isfinite({c}) THEN {d.epoch_ns(c)} END",
                f"CASE WHEN NOT isfinite({c}) THEN CAST({c} AS VARCHAR) END"]
    us = d.epoch_us(f"TRY_CAST({c} AS TIMESTAMP)", n.TS) if family == n.DATE else d.epoch_us(c, family)
    if ns:
        us = f"(CASE WHEN {us} BETWEEN {-_MAX_US_AS_NS} AND {_MAX_US_AS_NS} THEN {us} * 1000 END)"
    us = f"(CASE WHEN isfinite({c}) THEN {us} END)"
    return [us, f"CASE WHEN {us} IS NULL THEN CAST({c} AS VARCHAR) END"]


def pair_args(d: DuckDBDialect, plan: n.ColumnPlan) -> tuple[list[str], list[str]]:
    """The SQL items to hash for column ``plan`` on the left and on the right side."""
    c = d.quote(plan.name)
    lt, rt = plan.left_type, plan.right_type
    lf, rf = plan.left_family, plan.right_family
    if lt == rt:
        arg = d.hash_arg(c, lt)
        return [arg], [arg]
    exact = (n.INT, n.DECIMAL)
    if lf in exact and rf in exact:
        form = _exact_pair(lt, rt)
        if form is not None:
            return [form(c)], [form(c)]
    elif lf == rf == n.FLOAT:
        return [f"CAST({c} AS DOUBLE)"], [f"CAST({c} AS DOUBLE)"]
    elif lf in exact and rf == n.FLOAT:
        return _exact_and_float(d, c, lt, c, rt)
    elif lf == n.FLOAT and rf in exact:
        right, left = _exact_and_float(d, c, rt, c, lt)
        return left, right
    elif {lf, rf} <= {n.DATE, n.TS, n.TSTZ, n.TS_NS}:
        ns = n.TS_NS in (lf, rf)
        return _temporal(d, c, lf, ns), _temporal(d, c, rf, ns)
    return ([d.fp_canon(c, lf, plan.left_mode, lt)], [d.fp_canon(c, rf, plan.right_mode, rt)])
