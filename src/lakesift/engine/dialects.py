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

    # -- fingerprints: a 64-bit value split into two unsigned 32-bit halves ---------------------
    supports_native = False

    def hex64(self, hex_expr: str) -> str:  # pragma: no cover - abstract
        """The first 16 hex digits of ``hex_expr`` as a **signed** 64-bit integer (two's
        complement), identical on every engine. Summed per bucket into an exact wide integer
        (Postgres numeric, DuckDB HUGEINT; Redshift/Databricks would need DECIMAL(38,0))."""
        raise NotImplementedError

    def hi32(self, v: str) -> str:
        return f"(({v} >> 32) & 4294967295)"

    def lo32(self, v: str) -> str:
        return f"({v} & 4294967295)"

    def native_hash(self, cols: Sequence[tuple[str, str]], seed: int) -> str:  # pragma: no cover
        """64-bit hash of the row's values in this engine's own exact text; ``cols`` are
        ``(sql, family)`` pairs. Must give different values different input (no ambiguity)."""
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

    power_fn = "power"

    def float_fp(self, col: str) -> str:
        """Exact fingerprint text of a double for the bucket scan: ``[-]MpE`` with
        ``|x| = M * 2^(E-52)``, M an integer, E = floor(log2|x| - 0.5); '0', 'NaN', 'Inf', '-Inf'.

        Only arithmetic every engine has (ln, power, multiply by a power of two, which is exact),
        and about 25% cheaper than ``%.16e`` on Postgres. Different doubles always give different
        texts. Two engines whose ``ln`` differs by an ulp can give two texts for the same double
        when log2|x| lies within ~1e-15 of k + 0.5; that only costs a drill-down, because the rows
        that are fetched are compared on the ``%.16e`` text.
        """
        x = f"CAST({col} AS {self.double_type})"
        two = f"CAST(2 AS {self.double_type})"
        a = f"abs({x})"
        e = f"floor(ln({a}) / ln({two}) - 0.5)"
        et = self.to_text(f"CAST({e} AS BIGINT)")
        body = self.to_text(f"CAST({a} * {self.power_fn}({two}, 52 - {e}) AS BIGINT)")
        # below 2^-971 the single power of two would overflow; split it (both factors exact)
        tiny = self.to_text(f"CAST(({a} * {self.power_fn}({two}, 600)) * {self.power_fn}({two}, -548 - {e}) AS BIGINT)")
        mag = f"(CASE WHEN {a} < 1e-290 THEN {tiny} ELSE {body} END || 'p' || {et})"
        return (f"(CASE WHEN {col} IS NULL THEN NULL WHEN {self.is_nan(x)} THEN 'NaN'"
                f" WHEN {x} = {self.pos_inf()} THEN 'Inf' WHEN {x} = {self.neg_inf()} THEN '-Inf'"
                f" WHEN {x} = 0 THEN '0' WHEN {x} < 0 THEN '-' || {mag} ELSE {mag} END)")

    def fp_canon(self, col: str, family: str, mode: str) -> str:
        """Canonical text used only inside the bucket-scan fingerprint (cheaper exact forms)."""
        if mode == n.M_FLOAT:
            return self.float_fp(col)
        return self.canon(col, family, mode)

    # -- canonical text ----------------------------------------------------------------------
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
                f" ELSE {self.float_e17(x)} END)"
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

    def field(self, canon_expr: str, mode: str = n.M_TEXT) -> str:
        """One field of :func:`normalize.field_text`. ``canon_expr`` appears exactly once, so an
        engine without common-subexpression elimination evaluates it once."""
        q = "''''"  # SQL literal holding one single quote
        inner = canon_expr if mode in n.QUOTE_FREE_MODES else f"replace({canon_expr}, {q}, '{q}')"
        return f"coalesce({q} || {inner} || {q}, '{n.NULL_TOKEN}')"

    def concat(self, parts: Sequence[str]) -> str:
        return f" || '{n.FIELD_SEP}' || ".join(parts) if parts else "''"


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

    supports_native = True

    def hex64(self, hex_expr: str) -> str:
        u = f"CAST(CAST(('0x' || substr({hex_expr}, 1, 16)) AS UBIGINT) AS HUGEINT)"
        return f"({u} - CASE WHEN {u} >= 9223372036854775808 THEN 18446744073709551616 ELSE 0 END)"

    def hi32(self, v: str) -> str:
        return f"CAST(({v} >> 32) AS BIGINT)"

    def lo32(self, v: str) -> str:
        return f"CAST(({v} & 4294967295) AS BIGINT)"

    def native_hash(self, cols: Sequence[tuple[str, str]], seed: int) -> str:
        # hash() takes the typed values directly (64-bit UBIGINT); stable within one DuckDB
        # build, and both sides of a DuckDB-to-DuckDB comparison run in the same process.
        vals = ", ".join(c for c, _ in cols)
        return f"hash({vals}{', ' + str(int(seed)) if seed else ''})"

    def pos_inf(self) -> str:
        return "CAST('inf' AS DOUBLE)"

    def neg_inf(self) -> str:
        return "CAST('-inf' AS DOUBLE)"

    def epoch_us(self, expr: str, family: str) -> str:
        if family == n.TS_NS:
            # Floor to microseconds explicitly (the reference rule). epoch_us() on a
            # TIMESTAMP_NS floors in DuckDB 2.0 but truncates toward zero in 1.5 and earlier,
            # which moves pre-1970 values with a sub-microsecond part up by 1 µs.
            ns = f"epoch_ns({expr})"
            return f"(({ns} - ((({ns} % 1000) + 1000) % 1000)) // 1000)"
        return f"epoch_us({expr})"

    def epoch_ns(self, expr: str) -> str:
        return f"epoch_ns({expr})"

    def blob_hex(self, expr: str) -> str:
        return f"lower(hex({expr}))"

    def float_e17(self, x: str) -> str:
        return f"printf('%.16e', {x})"

    power_fn = "pow"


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

    supports_native = True

    def hex64(self, hex_expr: str) -> str:
        return f"CAST(CAST(('x' || substr({hex_expr}, 1, 16)) AS bit(64)) AS BIGINT)"

    def native_hash(self, cols: Sequence[tuple[str, str]], seed: int) -> str:
        # Unambiguous and ~3x cheaper than ROW(...)::text: text values are quoted with escaping
        # (quote_nullable: NULL -> NULL, 'NULL' -> 'NULL' quoted), other supported types print
        # without commas and never as 'N', so 'N' marks their NULL. Floats print as shortest
        # round-trip text, so different doubles never share a text.
        parts = [f"quote_nullable({c})" if fam == n.TEXT else f"coalesce(CAST({c} AS TEXT), 'N')"
                 for c, fam in cols]
        return f"hashtextextended(concat_ws(',', {', '.join(parts)}), {int(seed)})"

    def pos_inf(self) -> str:
        return "'Infinity'::double precision"

    def neg_inf(self) -> str:
        return "'-Infinity'::double precision"

    def epoch_us(self, expr: str, family: str) -> str:
        return f"CAST(EXTRACT(EPOCH FROM {expr}) * 1000000 AS BIGINT)"

    def blob_hex(self, expr: str) -> str:
        return f"encode({expr}, 'hex')"

    def canon(self, col: str, family: str, mode: str) -> str:
        if mode == n.M_EXACT and family == n.DECIMAL:
            # trim_scale (PG 13+) drops trailing zeros in one call; numeric has no negative zero.
            return f"CAST(trim_scale({col}) AS TEXT)"
        return super().canon(col, family, mode)

    def float_e17(self, x: str) -> str:
        return f"ltrim(to_char({x}, '9.9999999999999999EEEE'))"


DIALECTS = {"duckdb": DuckDBDialect(), "postgres": PostgresDialect()}
