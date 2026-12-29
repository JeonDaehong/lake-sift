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

"""Small SQL helpers shared across the core and source adapters."""

from __future__ import annotations


def quote_identifier(name: str) -> str:
    """Safely quote a SQL identifier (column/table name) for DuckDB."""
    return '"' + name.replace('"', '""') + '"'


# Exact conversions between exact numbers and floats in DuckDB. DuckDB's own casts from DECIMAL
# to FLOAT/DOUBLE and back are not exact (CAST(0.1::DOUBLE AS DECIMAL(20,18)) gives
# 0.100000000000000000, though the double is 0.1000000000000000055...), so both directions go
# through text: parsing text into a float rounds correctly, printf('%.Nf') prints a double's
# digits correctly rounded at N, and parsing those into a DECIMAL rounds half away from zero.
#
# How many digits: a double f = M * 2^E (M < 2^53) that is not on the grid of 10^-S lies at
# least 2^E * 10^-S from it, so printing N >= S - E * log10(2) digits never moves a digit at
# or above position S. For |f| >= 10^-S, -E < 53 + 3.33 * S, so N = 2 * S + 20 is enough.

from decimal import ROUND_FLOOR, Context, Decimal  # noqa: E402

from .rules import DECIMAL_TYPE  # noqa: E402


def _digits(scale: int) -> int:
    return 2 * scale + 20


def exact_to_float(expr: str, float_type: str) -> str:
    """The float nearest to the integer or decimal ``expr`` (NULL when out of range)."""
    return f"TRY_CAST(CAST({expr} AS VARCHAR) AS {float_type})"


def float_to_exact(expr: str, exact_type: str, scale: int) -> str:
    """The float ``expr`` rounded to ``exact_type`` of ``scale`` (0 for integers); NULL when it
    does not fit, NaN or infinity. Exact for every float that is the nearest one to a value
    of that scale (see above); integers also go through text, since DuckDB 1.x casts the double
    -2^127 to NULL as a HUGEINT."""
    digits = _digits(scale) if scale else 0
    return f"TRY_CAST(printf('%.{digits}f', CAST({expr} AS DOUBLE)) AS {exact_type})"


def _abs_below(x: str, scale: int, h: Decimal) -> str:
    """SQL that is TRUE only when |x| < h (and for most such x): exact on a DECIMAL, where a
    conversion to DOUBLE is slow; for an integer through a double, against h / 2 so that the
    conversion's error does not matter (abs() of the smallest HUGEINT, or a negative bound for
    UHUGEINT, would fail)."""
    if not scale:
        return f"abs(CAST({x} AS DOUBLE)) < {float(h) / 2!r}"
    h = h.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_FLOOR, context=Context(prec=200))
    if h >= Decimal(10) ** (38 - scale):
        return "TRUE"
    return f"abs({x}) < CAST('{h:f}' AS DECIMAL(38,{scale}))"


def decimal_text(expr: str, digits: int, scale: int) -> str:
    """The text of a DECIMAL(digits, scale), all ``scale`` digits, as printf('%.Sf') prints it:
    when no digit can stand before the point, DuckDB prints 0.10 as ".10"."""
    t = f"CAST({expr} AS VARCHAR)"
    if digits > scale:
        return t
    return (f"(CASE WHEN {t} LIKE '.%' THEN '0' || {t} "
            f"WHEN {t} LIKE '-.%' THEN '-0' || substr({t}, 2) ELSE {t} END)")


def exact_round_trips(expr: str, exact_type: str, scale: int, float_type: str,
                      nearest: str | None = None) -> str:
    """SQL boolean: the integer or decimal ``expr`` converts to its nearest ``float_type`` and
    back unchanged. ``nearest``, when given, is that nearest float (saves converting again).

    Values with less than 2^51 (float: 2^22) units of the last place always do: the nearest
    float is then closer than half a unit."""
    units = 2**22 if float_type.upper() == "FLOAT" else 2**51
    fast = _abs_below(expr, scale, Decimal(units).scaleb(-scale))
    text = f"CAST({expr} AS VARCHAR)"
    fd = f"CAST({nearest or f'TRY_CAST({text} AS {float_type})'} AS DOUBLE)"
    if not scale:
        back = float_to_exact(fd, exact_type, 0)
        # COALESCE: text above the float range parses as infinity, which converts back to NULL
        return f"COALESCE(CASE WHEN {fast} THEN TRUE ELSE {back} = {expr} END, FALSE)"
    # x rounds back from its nearest float f only if |x - f| <= half a unit u/2. Most x are
    # much farther, which shows without printing: with a = trunc(f), b = f - a is exact, and
    # so is x - a as a DECIMAL; the double g of (x - a) - b is then off by at most
    # (|b| + |g|) * 2^-52, so |g| * (1 - 2^-51) > u/2 + |b| * 2^-51 proves it. (Each value
    # appears once: DuckDB does not share a repeated expression inside CASE, AND or OR, and
    # converting a DECIMAL(38, s) is not cheap.) A NULL on the way (a too large to cast)
    # leaves the row to the exact branches below.
    #
    # Those use printf('%.Sf'), which rounds f's exact value correctly and so agrees with
    # rounding half away from zero except on an exact tie: f * 2^(S + 1) an odd integer
    # (exact in a double; above 2^53 every double is even). Off a tie it is one text compare
    # (decimal_text() prints all S digits, as printf does); a tie takes the slow exact
    # conversion.
    m = DECIMAL_TYPE.fullmatch(exact_type.upper())
    shown = decimal_text(expr, int(m.group(1)) if m else 38, scale)
    whole = f"trunc({fd})"
    rest = f"({expr} - TRY_CAST(TRY_CAST({whole} AS HUGEINT) AS DECIMAL(38,{scale})))"
    g = f"(TRY_CAST(CAST({rest} AS VARCHAR) AS DOUBLE) - ({fd} - {whole}))"
    half = repr(float(Decimal(1).scaleb(-scale)) / 2)
    e = repr(2.0**-51)
    far = f"abs({g}) * {1 - 2.0**-51!r} > {half} + abs({fd} - {whole}) * {e}"
    tie = f"abs(({fd} * {float(2 ** (scale + 1))!r}) % 2) = 1"
    slow = f"{float_to_exact(fd, exact_type, scale)} = {expr}"
    return (f"COALESCE(CASE WHEN {fast} THEN TRUE WHEN {far} THEN FALSE WHEN {tie} THEN {slow} "
            f"ELSE printf('%.{scale}f', {fd}) = {shown} END, FALSE)")


def exact_equals_float(x: str, exact_type: str, scale: int, f: str, float_type: str) -> str:
    """SQL that is TRUE when the integer or decimal ``x`` equals the float ``f`` by the rules:
    ``f`` is the nearest float to ``x`` and rounds back to ``x``; NULL equals NULL."""
    return (f"(CASE WHEN {x} IS NULL OR {f} IS NULL THEN {x} IS NULL AND {f} IS NULL "
            f"WHEN {exact_to_float(x, float_type)} = {f} "
            f"THEN {exact_round_trips(x, exact_type, scale, float_type, f)} ELSE FALSE END)")


def exact_float_within(x: str, scale: int, f: str, tol: Decimal) -> str:
    """SQL that is TRUE when |x - f| <= tol for the exact values of the non-NULL integer or
    decimal ``x`` (of ``scale``) and float ``f``; FALSE otherwise, never NULL.

    Both are taken on the grid of 10^-S, S = the larger of the scales of ``x`` and ``tol``: x
    is on it, and f lies between its floor and ceiling there, so |x - f| <= tol is decided
    exactly from the floor and ceiling. Not decided (FALSE, so only exact equality counts): NaN
    and infinity, S above 36, and a value of 10^(37 - S) or more."""
    s_tol = max(0, -tol.normalize().as_tuple().exponent)
    big = max(scale, s_tol)
    if big > 36:
        return "FALSE"
    fit, dec = f"DECIMAL(37,{big})", f"DECIMAL(38,{big})"
    top = Decimal(10) ** (37 - big)
    unit = Decimal(1).scaleb(-big)
    fd = f"CAST({f} AS DOUBLE)"
    xs = f"TRY_CAST({x} AS {fit})"
    txt = f"printf('%.{_digits(big)}f', {fd})"
    cut = f"strpos({txt}, '.') + {big}" if big else f"strpos({txt}, '.') - 1"
    small = f"abs({fd}) < CAST('1e-{big}' AS DOUBLE)"
    trunc = f"(CASE WHEN {small} THEN CAST(0 AS {fit}) ELSE TRY_CAST(left({txt}, {cut}) AS {fit}) END)"
    rest = (f"(CASE WHEN {small} THEN {fd} <> 0 "
            f"ELSE ltrim(substr({txt}, strpos({txt}, '.') + {big} + 1), '0') <> '' END)")
    if tol >= 2 * top:  # wider than any two values that fit can be apart
        return (f"COALESCE(isfinite({fd}) AND {xs} IS NOT NULL AND {trunc} IS NOT NULL, FALSE)")
    t_a = f"CAST('{tol:f}' AS {dec})"
    t_b = f"CAST('{tol - unit:f}' AS {dec})"
    # f's ceiling is trunc + unit when f > 0 has digits beyond S (its floor: trunc - unit, f < 0)
    up = f"CAST({trunc} AS {dec}) - CAST({xs} AS {dec}) <= (CASE WHEN {fd} > 0 AND {rest} THEN {t_b} ELSE {t_a} END)"
    down = f"CAST({xs} AS {dec}) - CAST({trunc} AS {dec}) <= (CASE WHEN {fd} < 0 AND {rest} THEN {t_b} ELSE {t_a} END)"
    return (f"COALESCE(CASE WHEN NOT isfinite({fd}) OR {xs} IS NULL OR {trunc} IS NULL THEN FALSE "
            f"ELSE ({up}) AND ({down}) END, FALSE)")


def exact_float_close(x: str, exact_type: str, scale: int, f: str, float_type: str,
                      tol: Decimal) -> str:
    """SQL that is TRUE when the integer or decimal ``x`` equals the float ``f``
    (`exact_equals_float`) or is within ``tol`` of it (`exact_float_within`); never NULL.

    Most rows are decided in doubles first. With xd the double nearest to x, d = |xd - f|
    is off from |x - f| by less than (|xd| + d) * 2^-52 <= (|f| + 2d) * 2^-52, and the double
    nearest to ``tol`` by less than tol * 2^-53; a margin of (|f| + 2d + tol) * 2^-50 covers
    both, so d <= tol - margin means within, and d > tol + margin means neither within nor
    equal (an equal float is at most 2^-52 of |f| away; FLOAT: 2^-23, so that margin uses
    2^-21). Each is written with d once (see `exact_round_trips`). Only rows in between, NaN,
    infinity and values of 10^(37 - S) / 2 or more take the exact path."""
    same = exact_equals_float(x, exact_type, scale, f, float_type)
    s_tol = max(0, -tol.normalize().as_tuple().exponent)
    big = max(scale, s_tol)
    if big > 36:
        return same
    within = exact_float_within(x, scale, f, tol)
    half_top = Decimal(10) ** (37 - big) / 2
    fd = f"CAST({f} AS DOUBLE)"
    t = f"CAST('{tol:f}' AS DOUBLE)"
    d = f"abs(TRY_CAST(CAST({x} AS VARCHAR) AS DOUBLE) - {fd})"
    e_in, e_out = 2.0**-50, (2.0**-21 if float_type.upper() == "FLOAT" else 2.0**-50)
    near_in = f"{d} * {1 + 2 * e_in!r} + (abs({fd}) + {t}) * {e_in!r} <= {t}"
    far_out = f"{d} * {1 - 2 * e_out!r} - (abs({fd}) + {t}) * {e_out!r} > {t}"
    fits = f"isfinite({fd}) AND abs({fd}) < {float(half_top)!r} AND {_abs_below(x, scale, half_top)}"
    return (f"(CASE WHEN {x} IS NULL OR {f} IS NULL THEN {x} IS NULL AND {f} IS NULL "
            f"WHEN NOT COALESCE({fits}, FALSE) THEN {same} OR {within} "
            f"WHEN {near_in} THEN TRUE WHEN {far_out} THEN FALSE "
            f"ELSE {same} OR {within} END)")
