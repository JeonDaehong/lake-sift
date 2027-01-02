"""SQL generators: each dialect turns the normalization spec into SQL that runs inside the engine.

The generated text must be byte-identical to :func:`lakesift.engine.normalize.canonical_text`; the
conformance tests compare them value by value. Only identifiers come from the user, and they are
always quoted with :meth:`Dialect.quote`. Values are never interpolated except bucket numbers,
which are Python ints produced by the engine itself.
"""

from __future__ import annotations

import re
from typing import Sequence

from lakesift import rules
from lakesift._sql import decimal_text, exact_round_trips, exact_to_float

from . import normalize as n


class Dialect:
    name = "abstract"
    text_type = "TEXT"
    double_type = "DOUBLE PRECISION"
    float32_type = "REAL"
    squote = "''''"  # SQL for a string holding one single quote ...
    squote2 = "''''''"  # ... and two
    tiny_double = "1e-290"  # SQL for the double 1e-290 (compared only, need not be exact)
    # Text longer than this many bytes cannot be built in the engine (None: no such limit). A
    # side with a limit gets a text or binary value into the row text as its md5 (see field()).
    max_text: int | None = None

    # -- identifiers -------------------------------------------------------------------------
    def quote(self, ident: str) -> str:
        if "\x00" in ident:
            raise ValueError("identifier contains a NUL byte")
        return '"' + ident.replace('"', '""') + '"'

    def rule_type(self, type_name: str) -> str:  # pragma: no cover - abstract
        """The DuckDB type that :mod:`lakesift.rules` sees for one of this engine's types."""
        raise NotImplementedError

    def family(self, type_name: str) -> str:
        return n.family_of(self.rule_type(type_name))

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
    supports_typed = False  # lakesift.engine.typed_hash has forms for this engine

    def hex64(self, hex_expr: str) -> str:  # pragma: no cover - abstract
        """The first 16 hex digits of ``hex_expr`` as a **signed** 64-bit integer (two's
        complement), identical on every engine. Summed per bucket into an exact wide integer
        (Postgres numeric, DuckDB HUGEINT; Redshift and Databricks a DECIMAL)."""
        raise NotImplementedError

    def hi32(self, v: str) -> str:
        return f"(({v} >> 32) & 4294967295)"

    def lo32(self, v: str) -> str:
        return f"({v} & 4294967295)"

    def native_hash(self, cols: Sequence[tuple[str, str, str]], seed: int) -> str:  # pragma: no cover
        """64-bit hash of the row's values, computed by this engine's own hash function; ``cols``
        are ``(sql, family, rule type)`` triples. The hashes of a bucket are summed, so besides
        giving different rows different hashes, the hash of a row must not be a sum or XOR of
        parts that belong to single columns: two rows that swap a value could then keep the sum."""
        raise NotImplementedError

    def pos_inf(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def neg_inf(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def epoch_us(self, expr: str, family: str) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    def days(self, expr: str) -> str:
        """Days since 1970-01-01 of a DATE, an integer."""
        return f"({expr} - DATE '1970-01-01')"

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
        mag = f"(CASE WHEN {a} < {self.tiny_double} THEN {tiny} ELSE {body} END || 'p' || {et})"
        return (f"(CASE WHEN {col} IS NULL THEN NULL WHEN {self.is_nan(x)} THEN 'NaN'"
                f" WHEN {x} = {self.pos_inf()} THEN 'Inf' WHEN {x} = {self.neg_inf()} THEN '-Inf'"
                f" WHEN {x} = 0 THEN '0' WHEN {x} < 0 THEN '-' || {mag} ELSE {mag} END)")

    def fp_canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        """Canonical text used only inside the bucket-scan fingerprint (cheaper exact forms)."""
        if mode == n.M_FLOAT:
            return self.float_fp(col)
        if mode in n.EXACT_AS_FLOAT_MODES:
            return self._exact_as_float(col, family, mode, type_name, fp=True)
        return self.canon(col, family, mode, type_name)

    # Whether exact_float_ok is exact for decimals; if not, a decimal against a float is refused.
    exact_decimal_float = False

    def nearest_float(self, col: str, float_type: str) -> str:
        """The ``float_type`` value nearest to the exact number ``col``."""
        raise NotImplementedError  # pragma: no cover - abstract

    def exact_float_ok(self, col: str, type_name: str, float_type: str) -> str:
        """SQL boolean: the exact number ``col`` (of rule type ``type_name``) converts to
        ``float_type`` and back unchanged (:func:`lakesift.rules.equal`)."""
        raise NotImplementedError  # pragma: no cover - abstract

    def _exact_as_float(self, col: str, family: str, mode: str, type_name: str, fp: bool) -> str:
        if not type_name:
            raise ValueError("comparing an exact number with a float needs its type")
        ft = self.float32_type if mode == n.M_FLOAT32_RT else self.double_type
        flt = f"CAST({self.nearest_float(col, ft)} AS {self.double_type})"
        as_float = self.float_fp(flt) if fp else self.canon(flt, n.FLOAT, n.M_FLOAT)
        marker = f"('x' || {self.canon(col, family, n.M_EXACT)})"
        return (f"(CASE WHEN {col} IS NULL THEN NULL WHEN {self.exact_float_ok(col, type_name, ft)}"
                f" THEN {as_float} ELSE {marker} END)")

    @staticmethod
    def _times_power_of_ten(text: str, zeros: int) -> str:
        """``text`` (an integer's text) times 10**zeros, appended as digits (no overflow)."""
        return f"(CASE WHEN {text} = '0' THEN '0' ELSE {text} || '{'0' * zeros}' END)"

    def decimal_text(self, col: str, type_name: str = "") -> str:
        """The plain text of a decimal, with a digit before the point."""
        return self.to_text(col)

    # -- canonical text ----------------------------------------------------------------------
    def canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        """SQL expression: canonical text of column expression ``col`` (NULL stays NULL).

        ``type_name`` is the rule type of ``col``; only the exact-as-float modes need it."""
        if mode == n.M_EXACT:
            if family == n.INT:
                return self.to_text(col)
            t = self.decimal_text(col, type_name)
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
            return self.to_text(self.days(col))
        if mode == n.M_TS_US:
            return self.to_text(self.epoch_us(col, family))
        if mode == n.M_TS_NS:
            return self.to_text(self.epoch_ns(col))
        if mode == n.M_UUID:
            return f"lower({self.to_text(col)})"
        if mode == n.M_BLOB:
            return self.blob_hex(col)
        if mode in n.EXACT_AS_FLOAT_MODES:
            return self._exact_as_float(col, family, mode, type_name, fp=False)
        if mode in (n.M_DATE_US, n.M_DATE_NS):
            secs = self.to_text(f"CAST({self.days(col)} AS BIGINT) * 86400")
            return self._times_power_of_ten(secs, 6 if mode == n.M_DATE_US else 9)
        if mode == n.M_US_AS_NS:
            return self._times_power_of_ten(self.to_text(self.epoch_us(col, family)), 3)
        raise ValueError(f"unknown mode {mode!r}")

    def field(self, canon_expr: str, mode: str = n.M_TEXT, digest: bool = False) -> str:
        """One field of :func:`normalize.field_text`. ``canon_expr`` appears exactly once, so an
        engine without common-subexpression elimination evaluates it once.

        With ``digest`` (both sides must use it) a text or binary value is replaced by its md5,
        so the row text stays short whatever the values hold."""
        q = self.squote
        if digest and mode in n.UNBOUNDED_MODES:
            inner = f"md5({canon_expr})"
        elif mode in n.QUOTE_FREE_MODES:
            inner = canon_expr
        else:
            inner = f"replace({canon_expr}, {q}, {self.squote2})"
        return f"coalesce({q} || {inner} || {q}, '{n.NULL_TOKEN}')"

    def concat(self, parts: Sequence[str]) -> str:
        return f" || '{n.FIELD_SEP}' || ".join(parts) if parts else "''"


class DuckDBDialect(Dialect):
    name = "duckdb"
    text_type = "VARCHAR"
    double_type = "DOUBLE"
    float32_type = "FLOAT"

    _ALIASES = {"REAL": "FLOAT", "TIMESTAMP_US": "TIMESTAMP",
                "TIMESTAMPTZ": "TIMESTAMP WITH TIME ZONE"}

    def rule_type(self, type_name: str) -> str:
        t = type_name.strip()
        u = t.upper()
        if u.startswith("ENUM("):
            return t
        return self._ALIASES.get(u, u)

    def octet_length(self, expr: str) -> str:
        return f"strlen({expr})"

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"CAST(('0x' || substr({hex_expr}, {start}, 8)) AS BIGINT)"

    def is_nan(self, x: str) -> str:
        return f"isnan({x})"

    def canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        text = super().canon(col, family, mode, type_name)
        if family in (n.DATE, n.TS, n.TSTZ, n.TS_NS):
            # epoch_us() of an infinite timestamp is NULL and would read as a missing value
            return f"(CASE WHEN isfinite({col}) THEN {text} ELSE {self.to_text(col)} END)"
        return text

    def decimal_text(self, col: str, type_name: str = "") -> str:
        m = rules.DECIMAL_TYPE.fullmatch(type_name)
        digits, scale = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
        return decimal_text(col, digits, scale)

    supports_native = True
    supports_typed = True

    def hex64(self, hex_expr: str) -> str:
        u = f"CAST(CAST(('0x' || substr({hex_expr}, 1, 16)) AS UBIGINT) AS HUGEINT)"
        return f"({u} - CASE WHEN {u} >= 9223372036854775808 THEN 18446744073709551616 ELSE 0 END)"

    def hi32(self, v: str) -> str:
        return f"CAST(({v} >> 32) AS BIGINT)"

    def lo32(self, v: str) -> str:
        return f"CAST(({v} & 4294967295) AS BIGINT)"

    # Types whose values hash() mixes as one 64-bit word (or as bytes). It hashes a 128-bit
    # value as hash(low half) XOR hash(high half), so 0 and -1 (and any value with equal halves)
    # share the hash 0; every type not named here goes through its exact text instead.
    _HASHED_AS_IS = (rules.INT64_TYPES | rules.FLOAT_TYPES
                     | {"BOOLEAN", "VARCHAR", "BLOB", "DATE", "TIMESTAMP", "TIMESTAMP_S",
                        "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP WITH TIME ZONE"})

    def hash_arg(self, col: str, type_name: str) -> str:
        """``col`` in a form that hash() gives different hashes for different values."""
        m = rules.DECIMAL_TYPE.fullmatch(type_name)
        if type_name in self._HASHED_AS_IS or (m and int(m.group(1)) <= 18):
            return col
        return self.to_text(col)

    def native_hash(self, cols: Sequence[tuple[str, str, str]], seed: int) -> str:
        return self.row_hash([self.hash_arg(c, t) for c, _, t in cols], seed)

    @staticmethod
    def row_hash(args: Sequence[str], seed: int) -> str:
        """The 64-bit hash (UBIGINT) of SQL expressions that hash() can take as they are."""
        # hash() may change between DuckDB versions: nothing is stored, and both sides are
        # hashed in the same process.
        #
        # hash(a, b) is mix(hash(a)) XOR hash(b). Summed as is, two rows (k1, x), (k2, y) and
        # their swap (k1, y), (k2, x) have equal sums whenever the hashes of k1 and k2 agree in
        # the bits where those of x and y differ (measured: 7 of 10^9 swaps, against 2^-64). The
        # outer hash() mixes the whole 64-bit word, so the sum no longer sees that structure.
        return f"hash(hash({', '.join(args)}{', ' + str(int(seed)) if seed else ''}))"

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
        if family == n.TS:
            # DuckDB 2.x computes epoch_us() of a TIMESTAMP_S/_MS through TIMESTAMP_NS, which
            # fails outside the years 1677-2262; a microsecond TIMESTAMP holds every such value.
            return f"epoch_us(CAST({expr} AS TIMESTAMP))"
        return f"epoch_us({expr})"

    def epoch_ns(self, expr: str) -> str:
        return f"epoch_ns({expr})"

    def blob_hex(self, expr: str) -> str:
        return f"lower(hex({expr}))"

    def float_e17(self, x: str) -> str:
        return f"printf('%.16e', {x})"

    exact_decimal_float = True

    def nearest_float(self, col: str, float_type: str) -> str:
        return exact_to_float(col, float_type)  # the SQL engine's conversion

    def exact_float_ok(self, col: str, type_name: str, float_type: str) -> str:
        return exact_round_trips(col, type_name, rules.decimal_scale(type_name) or 0, float_type)

    power_fn = "pow"


def _integer_float_ok(d: Dialect, col: str, type_name: str, float_type: str) -> str:
    if rules.decimal_scale(type_name) is not None or type_name == "NUMERIC":
        raise ValueError(f"a {d.name} decimal against a float is refused")
    step = 1024 if float_type == d.double_type else 2**39
    return (f"(CASE WHEN {col} BETWEEN -4611686018427387904 AND 4611686018427387904"
            f" THEN CAST({d.nearest_float(col, float_type)} AS bigint) = {col}"
            f" ELSE {col} % {step} = 0 END)")


class PostgresDialect(Dialect):
    """Postgres 14+ (``EXTRACT(EPOCH ...)`` returns exact numeric), UTF8 server encoding."""

    name = "postgres"
    text_type = "TEXT"
    double_type = "DOUBLE PRECISION"

    _INT = {"smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT"}
    _TEXT = re.compile(r"^(text|character varying(\(\d+\))?|character(\(\d+\))?|name|citext)$")
    _NUMERIC = re.compile(r"^numeric(?:\((\d+)(?:,(\d+))?\))?$")

    def rule_type(self, type_name: str) -> str:
        t = type_name.lower().strip()
        if t in self._INT:
            return self._INT[t]
        m = self._NUMERIC.match(t)
        if m:
            if m.group(1) is None:
                return "NUMERIC"  # no declared scale: no DuckDB type holds every value
            return f"DECIMAL({m.group(1)},{m.group(2) or 0})"
        if t == "real":
            return "FLOAT"
        if t == "double precision":
            return "DOUBLE"
        if t == "boolean":
            return "BOOLEAN"
        if self._TEXT.match(t):
            return "VARCHAR"
        if t == "date":
            return "DATE"
        if re.match(r"^timestamp(\(\d\))? without time zone$", t):
            return "TIMESTAMP"
        if re.match(r"^timestamp(\(\d\))? with time zone$", t):
            return "TIMESTAMP WITH TIME ZONE"
        if t == "uuid":
            return "UUID"
        if t == "bytea":
            return "BLOB"
        return t

    def nearest_float(self, col: str, float_type: str) -> str:
        return f"CAST({col} AS {float_type})"  # int -> float rounds to nearest

    def exact_float_ok(self, col: str, type_name: str, float_type: str) -> str:
        # Integers only: Postgres prints no exact float digits (float8 -> numeric keeps 15), so
        # a decimal against a float is refused (exact_decimal_float). An integer round-trips
        # only when the float holds it exactly. Below 2^62 the cast back to bigint tells; above,
        # the floats are the multiples of 2^10 (float4: 2^39). CASE fixes the order, so the cast
        # never overflows.
        return _integer_float_ok(self, col, type_name, float_type)

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"CAST(CAST(('x' || lpad(substr({hex_expr}, {start}, 8), 16, '0')) AS bit(64)) AS BIGINT)"

    def is_nan(self, x: str) -> str:
        return f"{x} = 'NaN'::double precision"

    supports_native = True

    def hex64(self, hex_expr: str) -> str:
        return f"CAST(CAST(('x' || substr({hex_expr}, 1, 16)) AS bit(64)) AS BIGINT)"

    def native_hash(self, cols: Sequence[tuple[str, str, str]], seed: int) -> str:
        # One hash over the text of the whole row, so a bucket's sum has no per-column parts.
        # Unambiguous and ~3x cheaper than ROW(...)::text: text values are quoted with escaping
        # (quote_nullable: NULL -> NULL, 'NULL' -> 'NULL' quoted), other supported types print
        # without commas and never as 'N', so 'N' marks their NULL. Floats print as shortest
        # round-trip text, so different doubles never share a text.
        parts = [f"quote_nullable({c})" if fam == n.TEXT else f"coalesce(CAST({c} AS TEXT), 'N')"
                 for c, fam, _ in cols]
        # hashtextextended follows the collation of its argument: under a nondeterministic one
        # (e.g. case-insensitive) texts that compare equal hash alike. "C" hashes the bytes.
        return f"hashtextextended(concat_ws(',', {', '.join(parts)}) COLLATE \"C\", {int(seed)})"

    def pos_inf(self) -> str:
        return "'Infinity'::double precision"

    def neg_inf(self) -> str:
        return "'-Infinity'::double precision"

    def epoch_us(self, expr: str, family: str) -> str:
        return f"CAST(EXTRACT(EPOCH FROM {expr}) * 1000000 AS BIGINT)"

    def blob_hex(self, expr: str) -> str:
        return f"encode({expr}, 'hex')"

    def canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        if mode == n.M_EXACT and family == n.DECIMAL:
            # trim_scale (PG 13+) drops trailing zeros in one call; numeric has no negative zero.
            return f"CAST(trim_scale({col}) AS TEXT)"
        if mode == n.M_TEXT:
            # Texts are compared code point by code point, never by the column's collation: a
            # nondeterministic one makes DISTINCT merge different keys and replace() fail.
            return f"(CAST({col} AS TEXT) COLLATE \"C\")"
        return super().canon(col, family, mode, type_name)

    def float_e17(self, x: str) -> str:
        return f"ltrim(to_char({x}, '9.9999999999999999EEEE'))"


class RedshiftDialect(Dialect):
    """Amazon Redshift, written from its documentation and tested by hand on Redshift Serverless.

    What differs from PostgreSQL (Redshift Database Developer Guide):

    * TEXT is VARCHAR(256), and a cast to it cuts longer values, so text is never cast.
    * EXTRACT(EPOCH ...) of a TIMESTAMP is an INTEGER (whole seconds). DATEDIFF counts the
      boundaries crossed, which for microseconds and days is the exact difference, as BIGINT.
    * SUM of a BIGINT is a BIGINT, so hashes are summed as DECIMAL(38,0).
    * A string holds at most 65535 bytes, so text enters the row text as its md5.
    * STRTOL reads hexadecimal digits within the signed 64-bit range.
    """

    name = "redshift"
    text_type = "VARCHAR(64)"  # numbers only, see canon()
    double_type = "DOUBLE PRECISION"
    tiny_double = "CAST('1e-290' AS DOUBLE PRECISION)"
    max_text = 65535

    _TYPES = {"smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT", "real": "FLOAT",
              "double precision": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
              "timestamp without time zone": "TIMESTAMP",
              "timestamp with time zone": "TIMESTAMP WITH TIME ZONE"}
    _TEXT = re.compile(r"^(?:text|bpchar|character(?: varying)?)(?:\((\d+)\))?$")
    _BINARY = re.compile(r"^(?:varbyte|varbinary|binary varying)(?:\((\d+)\))?$")
    _NUMERIC = re.compile(r"^numeric\((\d+),(\d+)\)$")

    def rule_type(self, type_name: str) -> str:
        t = type_name.lower().strip()
        if t in self._TYPES:
            return self._TYPES[t]
        m = self._NUMERIC.match(t)
        if m:
            return f"DECIMAL({m.group(1)},{m.group(2)})"
        m = self._TEXT.match(t)
        if m and int(m.group(1) or 0) <= self.max_text:
            return "VARCHAR"
        m = self._BINARY.match(t)
        if m and 0 < int(m.group(1) or 0) * 2 <= self.max_text:
            return "BLOB"  # its hexadecimal text fits in a string; a longer one is refused
        return t

    def nearest_float(self, col: str, float_type: str) -> str:
        return f"CAST({col} AS {float_type})"

    def exact_float_ok(self, col: str, type_name: str, float_type: str) -> str:
        return _integer_float_ok(self, col, type_name, float_type)

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"STRTOL(SUBSTRING({hex_expr}, {start}, 8), 16)"

    def hex64(self, hex_expr: str) -> str:
        hi, lo = self.hex32(hex_expr, 1), self.hex32(hex_expr, 9)
        return (f"CAST(({hi} - CASE WHEN {hi} >= 2147483648 THEN 4294967296 ELSE 0 END)"
                f" * 4294967296 + {lo} AS DECIMAL(38,0))")

    def is_nan(self, x: str) -> str:
        # By its text: where the rows are stored, NaN = NaN and NaN > 1 are false and x <> x is
        # NULL, while a constant is NaN = NaN. Seen on the service.
        return f"CAST({x} AS {self.text_type}) = 'NaN'"

    def pos_inf(self) -> str:
        return "CAST('Infinity' AS DOUBLE PRECISION)"

    def neg_inf(self) -> str:
        return "CAST('-Infinity' AS DOUBLE PRECISION)"

    def days(self, expr: str) -> str:
        return f"DATEDIFF(day, DATE '1970-01-01', {expr})"

    def epoch_us(self, expr: str, family: str) -> str:
        if family == n.TSTZ:
            expr = f"({expr} AT TIME ZONE 'UTC')"
        return f"DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00', {expr})"

    def time_us(self, expr: str) -> str:
        return f"DATEDIFF(microsecond, TIME '00:00:00', {expr})"

    def blob_hex(self, expr: str) -> str:
        return f"LOWER(TO_HEX({expr}))"

    def canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        if mode == n.M_TEXT:
            return col  # already VARCHAR (RedshiftSide.source_sql); a cast could cut it
        return super().canon(col, family, mode, type_name)


class DatabricksDialect(Dialect):
    """Databricks SQL warehouses, written from the documentation; not yet run against the service.

    What differs (Databricks SQL language manual): backtick-quoted identifiers; adjacent string
    literals are joined, so ``''`` inside a literal is not a quote and ``char(39)`` is used
    instead; ``conv`` reads hexadecimal digits; the sum of a BIGINT is a BIGINT, so hashes are
    summed as DECIMAL; TIMESTAMP is an instant and TIMESTAMP_NTZ has no zone.
    """

    name = "databricks"
    text_type = "STRING"
    double_type = "DOUBLE"
    float32_type = "FLOAT"
    squote = "char(39)"
    squote2 = "concat(char(39), char(39))"

    _TYPES = {"tinyint": "TINYINT", "smallint": "SMALLINT", "int": "INTEGER", "bigint": "BIGINT",
              "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "date": "DATE",
              "timestamp": "TIMESTAMP WITH TIME ZONE", "timestamp_ntz": "TIMESTAMP",
              "binary": "BLOB"}
    # A string with another collation is refused: its functions compare by that collation.
    _TEXT = re.compile(r"^(string|varchar\(\d+\)|char\(\d+\))( collate utf8_binary)?$")
    _DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")

    def quote(self, ident: str) -> str:
        if "\x00" in ident:
            raise ValueError("identifier contains a NUL byte")
        return "`" + ident.replace("`", "``") + "`"

    def rule_type(self, type_name: str) -> str:
        t = type_name.lower().strip()
        if t in self._TYPES:
            return self._TYPES[t]
        m = self._DECIMAL.match(t)
        if m:
            return f"DECIMAL({m.group(1)},{m.group(2)})"
        if self._TEXT.match(t):
            return "VARCHAR"
        return t

    def nearest_float(self, col: str, float_type: str) -> str:
        return f"CAST({col} AS {float_type})"

    def exact_float_ok(self, col: str, type_name: str, float_type: str) -> str:
        return _integer_float_ok(self, col, type_name, float_type)

    def hex32(self, hex_expr: str, start: int) -> str:
        return f"CAST(conv(substr({hex_expr}, {start}, 8), 16, 10) AS BIGINT)"

    def hex64(self, hex_expr: str) -> str:
        # a negative target base reads the 64 bits as a signed number
        return f"CAST(conv(substr({hex_expr}, 1, 16), 16, -10) AS DECIMAL(20,0))"

    def is_nan(self, x: str) -> str:
        return f"isnan({x})"

    def pos_inf(self) -> str:
        return "CAST('Infinity' AS DOUBLE)"

    def neg_inf(self) -> str:
        return "CAST('-Infinity' AS DOUBLE)"

    def days(self, expr: str) -> str:
        return f"unix_date({expr})"

    def epoch_us(self, expr: str, family: str) -> str:
        if family == n.TSTZ:
            return f"unix_micros({expr})"
        # timestampdiff takes TIMESTAMP: with the session in UTC the conversion keeps the value
        return f"timestampdiff(MICROSECOND, TIMESTAMP_NTZ '1970-01-01 00:00:00', {expr})"

    def blob_hex(self, expr: str) -> str:
        return f"lower(hex({expr}))"

    def canon(self, col: str, family: str, mode: str, type_name: str = "") -> str:
        if mode == n.M_TEXT:
            return col
        if mode == n.M_EXACT and family == n.DECIMAL:
            t = self.to_text(col)  # all digits up to the scale, no exponent
            if rules.decimal_scale(type_name):
                return f"trim(TRAILING '.' FROM trim(TRAILING '0' FROM {t}))"
            return t
        return super().canon(col, family, mode, type_name)


DIALECTS = {"duckdb": DuckDBDialect(), "postgres": PostgresDialect(),
            "redshift": RedshiftDialect(), "databricks": DatabricksDialect()}
