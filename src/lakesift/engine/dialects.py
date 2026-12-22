"""SQL generators: each dialect turns the normalization spec into SQL that runs inside the engine.

The generated text must be byte-identical to :func:`lakesift.engine.normalize.canonical_text`; the
conformance tests compare them value by value. Only identifiers come from the user, and they are
always quoted with :meth:`Dialect.quote`. Values are never interpolated except bucket numbers,
which are Python ints produced by the engine itself.
"""

from __future__ import annotations

import re
from typing import Sequence

from . import normalize as n


class Dialect:
    name = "abstract"
    text_type = "TEXT"
    double_type = "DOUBLE PRECISION"

    # -- identifiers -------------------------------------------------------------------------
    def quote(self, ident: str) -> str:
        if "\x00" in ident:
            raise ValueError("identifier contains a NUL byte")
        return '"' + ident.replace('"', '""') + '"'

    def family(self, type_name: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    # -- building blocks ---------------------------------------------------------------------
    def to_text(self, expr: str) -> str:
        return f"CAST({expr} AS {self.text_type})"

    def octet_length(self, expr: str) -> str:
        return f"octet_length({expr})"

    def hex32(self, hex_expr: str, start: int) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def is_nan(self, x: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def pos_inf(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def neg_inf(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def epoch_us(self, expr: str, family: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def epoch_ns(self, expr: str) -> str:
        raise NotImplementedError(f"{self.name} has no nanosecond timestamps")

    def blob_hex(self, expr: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def float_e17(self, x: str) -> str:  # pragma: no cover - abstract
        """``x`` (finite double) printed as ``%.16e``: 17 significant digits, correctly rounded."""
        raise NotImplementedError

    # -- canonical text ----------------------------------------------------------------------
    def _float_layout(self, t: str) -> str:
        """``[-]0.<digits>e<exp>`` from an engine's ``%.16e`` text ``t`` (finite, != 0).

        Mirrors :func:`lakesift.engine.normalize.canonical_float_text`.
        """
        tt = self.text_type
        m = f"split_part({t}, 'e', 1)"
        e = f"(CASE WHEN strpos({t}, 'e') > 0 THEN CAST(split_part({t}, 'e', 2) AS INTEGER) ELSE 0 END)"
        s = f"(CASE WHEN left({t}, 1) = '-' THEN '-' ELSE '' END)"
        a = f"ltrim({m}, '-')"
        ip = f"split_part({a}, '.', 1)"
        fp = f"split_part({a}, '.', 2)"
        d = f"({ip} || {fp})"
        lz = f"(length({d}) - length(ltrim({d}, '0')))"
        digits = f"rtrim(ltrim({d}, '0'), '0')"
        return f"({s} || '0.' || {digits} || 'e' || CAST({e} + length({ip}) - {lz} AS {tt}))"

    def canon(self, col: str, family: str, mode: str) -> str:
        """SQL expression: canonical text of column expression ``col`` (NULL stays NULL)."""
        if mode == n.M_EXACT:
            t = self.to_text(col)
            if family == n.INT:
                return t
            trimmed = f"(CASE WHEN strpos({t}, '.') > 0 THEN rtrim(rtrim({t}, '0'), '.') ELSE {t} END)"
            return f"(CASE WHEN {trimmed} = '-0' THEN '0' ELSE {trimmed} END)"
        if mode == n.M_FLOAT:
            x = f"CAST({col} AS {self.double_type})"
            return (
                f"(CASE WHEN {col} IS NULL THEN NULL"
                f" WHEN {self.is_nan(x)} THEN 'NaN'"
                f" WHEN {x} = {self.pos_inf()} THEN 'Inf'"
                f" WHEN {x} = {self.neg_inf()} THEN '-Inf'"
                f" WHEN {x} = 0 THEN '0'"
                f" ELSE {self._float_layout(self.float_e17(x))} END)"
            )
        if mode == n.M_BOOL:
            return f"(CASE WHEN {col} IS NULL THEN NULL WHEN {col} THEN 't' ELSE 'f' END)"
        if mode == n.M_TEXT:
            return self.to_text(col)
        if mode == n.M_DATE:
            return self.to_text(f"({col} - DATE '1970-01-01')")
        if mode == n.M_TS_US:
            return self.to_text(self.epoch_us(col, family))
        if mode == n.M_TS_NS:
            return self.to_text(self.epoch_ns(col))
        if mode == n.M_UUID:
            return f"lower({self.to_text(col)})"
        if mode == n.M_BLOB:
            return self.blob_hex(col)
        raise ValueError(f"unknown mode {mode!r}")

    def field(self, canon_expr: str) -> str:
        """Length-prefixed field; NULL becomes the bare token ``N``."""
        return (
            f"(CASE WHEN {canon_expr} IS NULL THEN '{n.NULL_TOKEN}' ELSE "
            f"{self.to_text(self.octet_length(canon_expr))} || ':' || {canon_expr} END)"
        )

    def concat(self, parts: Sequence[str]) -> str:
        return " || ".join(parts) if parts else "''"


class DuckDBDialect(Dialect):
    name = "duckdb"
    text_type = "VARCHAR"
    double_type = "DOUBLE"

    _INT = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT",
            "UINTEGER", "UBIGINT", "UHUGEINT"}

    def family(self, type_name: str) -> str:
        t = type_name.upper().strip()
        if t in self._INT:
            return n.INT
        if t.startswith("DECIMAL"):
            return n.DECIMAL
        if t in ("FLOAT", "DOUBLE", "REAL"):
            return n.FLOAT
        if t == "BOOLEAN":
            return n.BOOL
        if t == "VARCHAR" or t.startswith("ENUM("):
            return n.TEXT
        if t == "DATE":
            return n.DATE
        if t in ("TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_US"):
            return n.TS
        if t == "TIMESTAMP_NS":
            return n.TS_NS
        if t == "TIMESTAMP WITH TIME ZONE":
            return n.TSTZ
        if t == "UUID":
            return n.UUID
        if t == "BLOB":
            return n.BLOB
        return n.UNSUPPORTED

    def octet_length(self, expr: str) -> str:
        return f"strlen({expr})"

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"CAST(('0x' || substr({hex_expr}, {start}, 8)) AS BIGINT)"

    def is_nan(self, x: str) -> str:
        return f"isnan({x})"

    def pos_inf(self) -> str:
        return "CAST('inf' AS DOUBLE)"

    def neg_inf(self) -> str:
        return "CAST('-inf' AS DOUBLE)"

    def epoch_us(self, expr: str, family: str) -> str:
        return f"epoch_us({expr})"  # floors TIMESTAMP_NS, matching the reference

    def epoch_ns(self, expr: str) -> str:
        return f"epoch_ns({expr})"

    def blob_hex(self, expr: str) -> str:
        return f"lower(hex({expr}))"

    def float_e17(self, x: str) -> str:
        return f"printf('%.16e', {x})"


class PostgresDialect(Dialect):
    """Postgres 14+ (``EXTRACT(EPOCH ...)`` returns exact numeric), UTF8 server encoding."""

    name = "postgres"
    text_type = "TEXT"
    double_type = "DOUBLE PRECISION"

    _INT = {"smallint", "integer", "bigint"}
    _TEXT = re.compile(r"^(text|character varying(\(\d+\))?|character(\(\d+\))?|name|citext)$")

    def family(self, type_name: str) -> str:
        t = type_name.lower().strip()
        if t in self._INT:
            return n.INT
        if t.startswith("numeric"):
            return n.DECIMAL
        if t in ("real", "double precision"):
            return n.FLOAT
        if t == "boolean":
            return n.BOOL
        if self._TEXT.match(t):
            return n.TEXT
        if t == "date":
            return n.DATE
        if re.match(r"^timestamp(\(\d\))? without time zone$", t):
            return n.TS
        if re.match(r"^timestamp(\(\d\))? with time zone$", t):
            return n.TSTZ
        if t == "uuid":
            return n.UUID
        if t == "bytea":
            return n.BLOB
        return n.UNSUPPORTED

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"CAST(CAST(('x' || lpad(substr({hex_expr}, {start}, 8), 16, '0')) AS bit(64)) AS BIGINT)"

    def is_nan(self, x: str) -> str:
        return f"{x} = 'NaN'::double precision"

    def pos_inf(self) -> str:
        return "'Infinity'::double precision"

    def neg_inf(self) -> str:
        return "'-Infinity'::double precision"

    def epoch_us(self, expr: str, family: str) -> str:
        return f"CAST(EXTRACT(EPOCH FROM {expr}) * 1000000 AS BIGINT)"

    def blob_hex(self, expr: str) -> str:
        return f"encode({expr}, 'hex')"

    def float_e17(self, x: str) -> str:
        return f"ltrim(to_char({x}, '9.9999999999999999EEEE'))"


DIALECTS = {"duckdb": DuckDBDialect(), "postgres": PostgresDialect()}
