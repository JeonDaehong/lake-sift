"""The cross-engine value normalization spec and its Python reference implementation.

Every compared value becomes a *canonical text* chosen by a comparison *mode*. A row is its
fields joined with ``,``: each field is the canonical text in single quotes with quotes doubled,
and NULL is the bare token ``N``. So a separator inside a value, the string ``'<null>'``, an empty
string and NULL can never be confused with each other.

The SQL generators in :mod:`lakesift.engine.dialects` must produce byte-identical text. The
conformance tests check this against the functions below, which are the single source of truth.

Precision policy: never blur a value into "same".

* FLOAT/DOUBLE are compared **exactly**: the double printed correctly rounded to 17 significant
  digits, C ``%.16e`` layout (``1.0000000000000001e-01``), which identifies an IEEE-754 double
  uniquely and is printed byte-identically by Python, DuckDB ``printf`` and Postgres ``to_char``.
  "Shortest round-trip" text is *not* portable: at rounding boundaries
  Postgres' Ryu printer and Python/DuckDB pick different digits for the same double (measured:
  2.806635194614889e16 vs 2.8066351946148888e+16). REAL/FLOAT4 is widened to double first (exact).
* TIMESTAMP is compared as an integer count of microseconds since the epoch; nanoseconds when
  both sides store nanoseconds. When only one side can hold nanoseconds the pair is compared at
  microseconds (floor) and the plan records it.
* When a pair can only be compared at a lower precision (an integer or decimal against a float),
  the plan records which column was compared how. Nothing is rounded silently.
"""

from __future__ import annotations

import datetime as _dt
import decimal
import hashlib
import math
import uuid as _uuid
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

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

NULL_TOKEN = "N"
FIELD_SEP = ","
# canonical texts of these modes never contain a quote, so SQL may skip escaping them
QUOTE_FREE_MODES = frozenset({M_EXACT, M_FLOAT, M_BOOL, M_DATE, M_TS_US, M_TS_NS, M_UUID, M_BLOB})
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

    @property
    def lossy(self) -> bool:
        return any(n.startswith("lower precision") for n in self.notes)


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
    }[mode]


def plan_column(name: str, left_family: str, right_family: str) -> ColumnPlan:
    """Choose the comparison for a column pair. Raises on a type the engine cannot normalize."""
    for fam, side in ((left_family, "left"), (right_family, "right")):
        if fam == UNSUPPORTED:
            raise NormalizeError(
                f"column {name!r} has a type the bucket engine cannot normalize on the {side} "
                "side (nested/JSON/interval/time); exclude it explicitly"
            )
    lm, rm = _OWN_MODE[left_family], _OWN_MODE[right_family]
    notes: list[str] = []
    if lm == rm:
        if {left_family, right_family} == {TS, TSTZ}:
            notes.append("type differs: naive timestamp read as UTC")
        elif left_family != right_family:
            notes.append(f"type differs ({left_family} vs {right_family}); compared by value")
        return ColumnPlan(name, left_family, right_family, lm, rm, _precision_label(lm), tuple(notes))
    pair = {lm, rm}
    if pair == {M_EXACT, M_FLOAT}:
        exact_side = "left" if lm == M_EXACT else "right"
        notes.append(
            f"lower precision: the {exact_side} {left_family if lm == M_EXACT else right_family} "
            "values were cast to float64 (integers beyond 2^53 and long decimals are rounded)"
        )
        return ColumnPlan(name, left_family, right_family, M_FLOAT, M_FLOAT,
                          _precision_label(M_FLOAT) + " after cast", tuple(notes))
    if pair == {M_TS_US, M_TS_NS}:
        notes.append("lower precision: nanoseconds floored to microseconds (one side has no ns)")
        if TSTZ in (left_family, right_family):
            notes.append("type differs: naive timestamp read as UTC")
        return ColumnPlan(name, left_family, right_family, M_TS_US, M_TS_US,
                          _precision_label(M_TS_US), tuple(notes))
    # Incompatible families (e.g. text vs integer): each side keeps its own canonical form, so the
    # values are compared as canonical text and will normally differ. Report it as a schema change.
    notes.append(f"type differs ({left_family} vs {right_family}); compared as canonical text")
    return ColumnPlan(name, left_family, right_family, lm, rm,
                      f"{_precision_label(lm)} vs {_precision_label(rm)}", tuple(notes))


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


def canonical_text(v: Any, mode: str) -> str | None:
    """Canonical text of one value under a comparison mode; None for SQL NULL."""
    if v is None:
        return None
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
