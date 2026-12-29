"""The cross-engine value normalization spec and its Python reference implementation.

Every compared value becomes a *canonical text* chosen by a comparison *mode*. A row is its
fields joined with ``,``: each field is the canonical text in single quotes with quotes doubled,
and NULL is the bare token ``N``. So a separator inside a value, the string ``'<null>'``, an empty
string and NULL can never be confused with each other.

The SQL generators in :mod:`lakesift.engine.dialects` must produce byte-identical text. The
conformance tests check this against the functions below, which are the single source of truth.

Which pairs are equal is decided by :mod:`lakesift.rules`, the same rules the DuckDB SQL engine
uses. A pair the rules compare as text, or refuse, is refused here: the canonical forms below are
not any engine's text form. So are types this module has no canonical form for.

* FLOAT/DOUBLE are compared **exactly**: the double printed correctly rounded to 17 significant
  digits, C ``%.16e`` layout (``1.0000000000000001e-01``), which identifies an IEEE-754 double
  uniquely and is printed byte-identically by Python, DuckDB ``printf`` and Postgres ``to_char``.
  "Shortest round-trip" text is *not* portable: at rounding boundaries
  Postgres' Ryu printer and Python/DuckDB pick different digits for the same double (measured:
  2.806635194614889e16 vs 2.8066351946148888e+16). REAL/FLOAT4 is widened to double first (exact).
* An integer or decimal against a float: the exact value is printed as its float when it
  converts to the float and back unchanged, else as ``x`` and its exact text, which no float
  prints as.
* DATE and TIMESTAMP are compared as integer counts since the epoch: microseconds, or
  nanoseconds when one side stores nanoseconds (the other side's count times 1000).
"""

from __future__ import annotations

import datetime as _dt
import decimal
import hashlib
import math
import re
import uuid as _uuid
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any, Iterable, Sequence

from lakesift import rules

# Logical families a column type maps to.
INT = "int"
DECIMAL = "decimal"
FLOAT = "float"
BOOL = "bool"
TEXT = "text"
DATE = "date"
TS = "timestamp"  # naive, microsecond (or coarser) precision
TSTZ = "timestamptz"  # instant, microsecond precision
TS_NS = "timestamp_ns"  # naive, nanosecond precision
UUID = "uuid"
BLOB = "blob"
UNSUPPORTED = "unsupported"

# Comparison modes: how a value is turned into canonical text.
M_EXACT = "exact"  # integers and decimals: plain decimal, trailing zeros trimmed
M_FLOAT = "float64"
M_BOOL = "bool"
M_TEXT = "text"
M_DATE = "date"
M_TS_US = "ts_us"
M_TS_NS = "ts_ns"
M_UUID = "uuid"
M_BLOB = "blob"
M_FLOAT_RT = "exact_as_float64"  # an integer or decimal compared with a double
M_FLOAT32_RT = "exact_as_float32"  # ... with a 32-bit float
M_DATE_US = "date_as_us"  # a date compared with a timestamp: its midnight, microseconds
M_DATE_NS = "date_as_ns"  # ... with a nanosecond timestamp
M_US_AS_NS = "us_as_ns"  # a microsecond timestamp compared with a nanosecond one

_OWN_MODE = {
    INT: M_EXACT,
    DECIMAL: M_EXACT,
    FLOAT: M_FLOAT,
    BOOL: M_BOOL,
    TEXT: M_TEXT,
    DATE: M_DATE,
    TS: M_TS_US,
    TSTZ: M_TS_US,
    TS_NS: M_TS_NS,
    UUID: M_UUID,
    BLOB: M_BLOB,
}


def own_mode(family: str) -> str:
    """The mode a value of ``family`` is compared in with its own kind."""
    return _OWN_MODE[family]


NULL_TOKEN = "N"
FIELD_SEP = ","
# canonical texts of these modes never contain a quote, so SQL may skip escaping them
QUOTE_FREE_MODES = frozenset({M_EXACT, M_FLOAT, M_BOOL, M_DATE, M_TS_US, M_TS_NS, M_UUID, M_BLOB,
                              M_FLOAT_RT, M_FLOAT32_RT, M_DATE_US, M_DATE_NS, M_US_AS_NS})
# canonical texts of these modes have no length limit
UNBOUNDED_MODES = frozenset({M_TEXT, M_BLOB})
EXACT_AS_FLOAT_MODES = frozenset({M_FLOAT_RT, M_FLOAT32_RT})
# DuckDB type each family stands for when a caller gives families only
_TYPE_OF = {INT: "BIGINT", DECIMAL: "DECIMAL(38,10)", FLOAT: "DOUBLE", BOOL: "BOOLEAN",
            TEXT: "VARCHAR", DATE: "DATE", TS: "TIMESTAMP", TSTZ: "TIMESTAMP WITH TIME ZONE",
            TS_NS: "TIMESTAMP_NS", UUID: "UUID", BLOB: "BLOB"}
_EPOCH_DATE = _dt.date(1970, 1, 1)
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)


class NormalizeError(ValueError):
    """A column cannot be compared by the bucket engine."""


@dataclass(frozen=True)
class ColumnPlan:
    """How one column pair is compared: one mode per side, plus what the user must be told."""

    name: str
    left_family: str
    right_family: str
    left_mode: str
    right_mode: str
    precision: str  # human-readable: what exactly was compared
    notes: tuple[str, ...] = field(default_factory=tuple)
    left_type: str = ""  # DuckDB type the rules see (see Dialect.rule_type)
    right_type: str = ""

    @property
    def lossy(self) -> bool:
        return any(n.startswith("lower precision") for n in self.notes)


def family_of(rule_type: str) -> str:
    """The family of a DuckDB type string, UNSUPPORTED when there is no canonical form."""
    t = rule_type.upper().strip()
    if t in rules.INT64_TYPES or t in rules.INT128_TYPES:
        return INT
    if rules.DECIMAL_TYPE.fullmatch(t) or t == "NUMERIC":
        return DECIMAL
    if t in rules.FLOAT_TYPES:
        return FLOAT
    if t == "BOOLEAN":
        return BOOL
    if t == "VARCHAR" or t.startswith("ENUM("):
        return TEXT
    if t == "DATE":
        return DATE
    if t in ("TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS"):
        return TS
    if t == "TIMESTAMP_NS":
        return TS_NS
    if t == "TIMESTAMP WITH TIME ZONE":
        return TSTZ
    if t == "UUID":
        return UUID
    if t == "BLOB":
        return BLOB
    return UNSUPPORTED


def fits_int64(rule_type: str) -> bool:
    """An integer type whose every value fits a signed 64-bit integer."""
    t = rule_type.upper().strip()
    return t in rules.INT64_TYPES and t != "UBIGINT"


def _precision_label(mode: str) -> str:
    return {
        M_EXACT: "exact decimal value",
        M_FLOAT: "exact float64 value (17 significant digits)",
        M_BOOL: "exact",
        M_TEXT: "exact bytes (UTF-8)",
        M_DATE: "exact day",
        M_TS_US: "microseconds since epoch (UTC)",
        M_TS_NS: "nanoseconds since epoch",
        M_UUID: "exact (lower-case)",
        M_BLOB: "exact bytes",
        M_FLOAT_RT: "float64 value when exact, else the exact value",
        M_FLOAT32_RT: "float32 value when exact, else the exact value",
        M_DATE_US: "microseconds since epoch (midnight)",
        M_DATE_NS: "nanoseconds since epoch (midnight)",
        M_US_AS_NS: "nanoseconds since epoch",
    }[mode]


_EXACT_FAMILIES = (INT, DECIMAL)
_US_FAMILIES = (TS, TSTZ)


def _cross_modes(lf: str, rf: str) -> tuple[str, str] | None:
    """Modes for two different families that the rules convert into each other."""
    if lf in _EXACT_FAMILIES and rf == FLOAT:
        return M_FLOAT_RT, M_FLOAT
    if lf == DATE and rf in _US_FAMILIES:
        return M_DATE_US, M_TS_US
    if lf == DATE and rf == TS_NS:
        return M_DATE_NS, M_TS_NS
    if lf in _US_FAMILIES and rf == TS_NS:
        return M_US_AS_NS, M_TS_NS
    return None


def plan_column(name: str, left_family: str, right_family: str, left_type: str | None = None,
                right_type: str | None = None, *, key: bool = False) -> ColumnPlan:
    """Choose the comparison for a column pair, following :mod:`lakesift.rules`.

    ``left_type``/``right_type`` are the DuckDB types the rules see; without them each family
    stands for one type. Raises NormalizeError for a pair the bucket engine cannot compare by
    the rules: a type with no canonical form, a pair compared as text, a key pair refused.
    """
    what = "key column" if key else "column"
    lt = left_type if left_type is not None else _TYPE_OF.get(left_family, left_family)
    rt = right_type if right_type is not None else _TYPE_OF.get(right_family, right_family)
    rule = (rules.key_rule if key else rules.value_rule)(lt, rt)
    if rule == rules.REFUSE:
        raise NormalizeError(f"{what} {name!r} has types of different kinds on the two sides "
                             f"({lt} vs {rt}); cast them to one type first")
    for fam, side, t in ((left_family, "left", lt), (right_family, "right", rt)):
        if fam == UNSUPPORTED:
            raise NormalizeError(
                f"{what} {name!r} has a type the bucket engine cannot compare on the {side} "
                f"side ({t}); exclude it explicitly"
            )
    if rule == rules.AS_TEXT:
        raise NormalizeError(
            f"{what} {name!r} would be compared as text ({lt} vs {rt}), which the bucket engine "
            "cannot do; cast both sides to one type first"
        )
    lm, rm = _OWN_MODE[left_family], _OWN_MODE[right_family]
    notes: list[str] = []
    if TSTZ in (left_family, right_family) and left_family != right_family:
        notes.append("type differs: naive timestamp read as UTC")
    elif lt != rt:
        notes.append(f"type differs ({lt} vs {rt}); compared by value")
    if lm != rm:
        modes = _cross_modes(left_family, right_family)
        if modes is None:
            flipped = _cross_modes(right_family, left_family)
            modes = None if flipped is None else (flipped[1], flipped[0])
        if modes is None:  # the rules convert only inside one family; this is a gap here
            raise NormalizeError(f"{what} {name!r}: no comparison for {lt} vs {rt}")
        lm, rm = modes
        if M_FLOAT_RT in modes:
            # the rules convert the exact number to the float side's own type
            float_t = rt if lm == M_FLOAT_RT else lt
            if float_t.upper() == "FLOAT":
                lm, rm = (M_FLOAT32_RT, rm) if lm == M_FLOAT_RT else (lm, M_FLOAT32_RT)
            exact_t = lt if lm in EXACT_AS_FLOAT_MODES else rt
            if family_of(exact_t) == DECIMAL and rules.decimal_scale(exact_t) is None:
                raise NormalizeError(f"{what} {name!r}: a decimal without a declared scale "
                                     f"({exact_t}) cannot be compared with a double")
    label = _precision_label(lm) if lm == rm else f"{_precision_label(lm)} vs {_precision_label(rm)}"
    return ColumnPlan(name, left_family, right_family, lm, rm, label, tuple(notes), lt, rt)


# ---------------------------------------------------------------------------------------------
# Python reference implementation


def canon_float(v: float) -> str:
    v = float(v)
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "Inf" if v > 0 else "-Inf"
    if v == 0:
        return "0"
    return format(v, ".16e")


def float_fp_text(v: float) -> str:
    """Reference for :meth:`Dialect.float_fp`: ``[-]MpE`` with ``|v| = M * 2^(E-52)``, or
    '0', 'NaN', 'Inf', '-Inf'."""
    v = float(v)
    if math.isnan(v) or math.isinf(v) or v == 0:
        return canon_float(v)
    m, k = math.frexp(abs(v))  # |v| = m * 2^k, 0.5 <= m < 1
    e = k - 2 if m < math.sqrt(0.5) else k - 1
    # split so that no step leaves the double range; M is an integer below 2^54
    big = math.ldexp(m, k + 52 - e)
    return f"{'-' if v < 0 else ''}{int(big)}p{e}"


_FLOAT_FP = re.compile(r"(-?)(\d{1,17})p(-?\d{1,4})")


def float_from_fp(text: str) -> float:
    """The double :func:`float_fp_text` printed. ValueError when ``text`` is not such a text or
    names no double exactly."""
    if text in ("0", "NaN", "Inf", "-Inf"):
        return float(text)
    m = _FLOAT_FP.fullmatch(text)
    if m is None:
        raise ValueError("not a printed double")
    mant, e = int(m.group(2)), int(m.group(3))
    try:
        v = math.ldexp(mant, e - 52)
    except OverflowError:
        raise ValueError("not a double") from None
    if v == 0 or math.isinf(v) or Fraction(v) != Fraction(mant) * Fraction(2) ** (e - 52):
        raise ValueError("not a double")
    return -v if m.group(1) else v


def canon_exact(v: Any) -> str:
    if isinstance(v, bool):
        raise NormalizeError("a boolean is not an exact number")
    if isinstance(v, int):
        return str(v)
    d = v if isinstance(v, decimal.Decimal) else decimal.Decimal(str(v))
    if d.is_nan():
        return "NaN"
    if d.is_infinite():
        return "Infinity" if d > 0 else "-Infinity"
    t = format(d, "f")
    if "." in t:
        t = t.rstrip("0").rstrip(".")
    return "0" if t in ("-0", "") else t


def _epoch_us(v: Any) -> int:
    if isinstance(v, _dt.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=_dt.timezone.utc)
        delta = v - _EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    raise NormalizeError(f"not a timestamp: {v!r}")


def canonical_text(v: Any, mode: str, type_name: str | None = None) -> str | None:
    """Canonical text of one value under a comparison mode; None for SQL NULL.

    ``type_name`` (the DuckDB type) is needed by the exact-as-float modes only."""
    if v is None:
        return None
    if mode in EXACT_AS_FLOAT_MODES:
        if type_name is None:
            raise NormalizeError(f"{mode} needs the value's type")
        f = rules.to_float(v, "FLOAT" if mode == M_FLOAT32_RT else "DOUBLE")
        back = rules.from_float(f, type_name) if f is not None and math.isfinite(f) else None
        if back is not None and decimal.Decimal(back) == decimal.Decimal(v):
            return canon_float(f)
        return "x" + canon_exact(v)
    if mode in (M_DATE_US, M_DATE_NS):
        if isinstance(v, _dt.datetime):
            v = v.date()
        return str((v - _EPOCH_DATE).days * 86_400 * 10 ** (6 if mode == M_DATE_US else 9))
    if mode == M_US_AS_NS:
        return str(_epoch_us(v) * 1000)
    if mode == M_EXACT:
        return canon_exact(v)
    if mode == M_FLOAT:
        return canon_float(v)
    if mode == M_BOOL:
        return "t" if v else "f"
    if mode == M_TEXT:
        return str(v)
    if mode == M_DATE:
        if isinstance(v, _dt.datetime):
            v = v.date()
        return str((v - _EPOCH_DATE).days)
    if mode == M_TS_US:
        if isinstance(v, int):  # nanoseconds since epoch (a TIMESTAMP_NS value)
            return str(v // 1000)
        return str(_epoch_us(v))
    if mode == M_TS_NS:
        if isinstance(v, int):
            return str(v)
        return str(_epoch_us(v) * 1000)
    if mode == M_UUID:
        return str(_uuid.UUID(str(v))).lower()
    if mode == M_BLOB:
        return bytes(v).hex()
    raise NormalizeError(f"unknown mode {mode!r}")


def field_text(canonical: str | None) -> str:
    """One field: the canonical text in single quotes with quotes doubled; NULL is ``N``.

    Fields are joined with ``,`` (:func:`fields_text`). This is a prefix code (a quoted field
    ends at the first quote not followed by another), so no two rows share a text, and unlike a
    length prefix each canonical value appears once in the SQL that builds it.
    """
    if canonical is None:
        return NULL_TOKEN
    return "'" + canonical.replace("'", "''") + "'"


def fields_text(canonicals: Sequence[str | None]) -> str:
    return FIELD_SEP.join(field_text(c) for c in canonicals)


def row_text(values: Sequence[Any], modes: Sequence[str]) -> str:
    return fields_text([canonical_text(v, m) for v, m in zip(values, modes)])


def md5_hex(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def hi_lo(hex_digest: str) -> tuple[int, int]:
    """The first 64 bits of a hex digest as two unsigned 32-bit integers."""
    return int(hex_digest[0:8], 16), int(hex_digest[8:16], 16)


def signed64(hex_digest: str) -> int:
    """The first 64 bits of a hex digest as a signed (two's complement) integer."""
    v = int(hex_digest[0:16], 16)
    return v - (1 << 64) if v >= (1 << 63) else v


def bucket_of(key_text: str, buckets: int) -> int:
    return int(md5_hex(key_text)[0:8], 16) % buckets


def families_of(types: Iterable[str], mapper) -> list[str]:
    return [mapper(t) for t in types]
