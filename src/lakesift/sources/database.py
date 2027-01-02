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

"""What every database source shares: the columns and how each is read, the rows into DuckDB."""

from __future__ import annotations

import decimal
import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Sequence

from lakesift.redact import redact_error

if TYPE_CHECKING:
    import duckdb

_DECIMAL = re.compile(r"^DECIMAL\((\d+),(\d+)\)$")
_INTEGER = re.compile(r"-?[0-9]{1,38}")
_PLAIN_DECIMAL = re.compile(r"-?[0-9]{1,38}(\.[0-9]{1,38})?")
# Rows per round trip when reading differing buckets.
_FETCH_BATCH = 20_000
_SERVICE = re.compile(r"^[A-Za-z0-9_.\-]+$")


class SpecError(ValueError):
    """A database operand that does not name a table."""


def looks_like_connection(rest: str) -> bool:
    return bool("://" in rest or "@" in rest.split("/", 1)[0]
                or re.search(r"(^|\s)\w+\s*=", rest))


def split_service(rest: str, what: str, quotes: str = '"') -> tuple[str | None, str]:
    """``name/table`` -> (name, table); a slash inside a quoted name is not a separator."""
    slash = rest.find("/")
    quoted = [i for i in (rest.find(q) for q in quotes) if i >= 0]
    if slash < 0 or (quoted and min(quoted) < slash):
        return None, rest
    if not _SERVICE.match(rest[:slash]):
        raise SpecError(f"a {what} name holds only letters, digits, '_', '.' and '-'")
    return rest[:slash], rest[slash + 1:]


def parse_identifier(text: str, pos: int, *, quotes: str = '"', fold: bool = True) -> tuple[str, int]:
    """One identifier at ``text[pos:]``: quoted (the quote doubled inside) kept as written; bare
    folded to lower case with ``fold``, as PostgreSQL does. Returns (name, position after it)."""
    if pos < len(text) and text[pos] in quotes:
        quote, out, i = text[pos], [], pos + 1
        while True:
            j = text.find(quote, i)
            if j < 0:
                raise SpecError("unterminated quoted name")
            out.append(text[i:j])
            if j + 1 < len(text) and text[j + 1] == quote:
                out.append(quote)
                i = j + 2
                continue
            name = "".join(out)
            if not name:
                raise SpecError("empty quoted name")
            return name, j + 1
    i = pos
    while i < len(text) and text[i] not in './@' + quotes:
        i += 1
    name = text[pos:i]
    if not name:
        raise SpecError("empty name")
    if not re.fullmatch(r"[A-Za-z_\x80-\U0010ffff][A-Za-z0-9_$\x80-\U0010ffff]*", name):
        raise SpecError(f"{name!r} is not a plain name; put it in quotes")
    return (name.lower() if fold else name), i


@dataclass(frozen=True)
class ColumnRead:
    """How one database column is read into DuckDB."""

    name: str
    db_type: str
    duck_type: str | None  # None: no exact DuckDB type (``reason`` says why)
    select: str  # SQL on the database side (identifiers quoted)
    arrow: str  # how the fetched Python values become an Arrow array (``arrow_array``)
    reason: str | None = None
    note: str | None = None

    @property
    def exact(self) -> bool:
        return self.duck_type is not None


def _bool(text: str) -> bool:
    return {"t": True, "f": False}[text]


def _digits(text: str) -> int:
    if not _INTEGER.fullmatch(text):
        raise ValueError("not an integer")
    return int(text)


def _decimal(text: str) -> decimal.Decimal:
    if not _PLAIN_DECIMAL.fullmatch(text):
        raise ValueError("not a plain decimal")
    return decimal.Decimal(text)


def _hex(text: str) -> bytes:
    if not re.fullmatch(r"([0-9a-f]{2})*", text):
        raise ValueError("not hexadecimal")
    return bytes.fromhex(text)


def _float(text: str) -> float:
    from lakesift.engine.normalize import float_from_fp

    return float_from_fp(text)


# A warehouse column travels as the exact text its dialect prints; "text:<kind>" reads it back,
# strictly: anything that is not such a text is an error, never a guess.
_FROM_TEXT = {
    "int8": _digits, "int16": _digits, "int32": _digits, "int64": _digits,
    "date": _digits, "timestamp": _digits,
    "timestamptz": _digits, "time": _digits, "decimal": _decimal, "float32": _float,
    "float64": _float, "bool": _bool, "binary": _hex, "string": str,
}


def arrow_array(kind: str, duck_type: str | None, values: list[Any]):
    import pyarrow as pa

    if kind.startswith("text:"):
        kind = kind[5:]
        if any(v is not None and not isinstance(v, str) for v in values):
            raise TypeError("expected text")
        values = [None if v is None else _FROM_TEXT[kind](v) for v in values]
        if kind == "float32":
            import struct

            for v in values:  # pa.float32() would round a value that is not a 32-bit float
                if v is not None and v == v and struct.unpack("f", struct.pack("f", v))[0] != v:
                    raise ValueError("not a 32-bit float")
    if kind == "decimal":
        m = _DECIMAL.match(duck_type or "")
        return pa.array(values, type=pa.decimal128(int(m.group(1)), int(m.group(2))))
    if kind == "date":
        return pa.array(values, type=pa.int32()).cast(pa.date32())
    if kind == "timestamp":
        return pa.array(values, type=pa.int64()).cast(pa.timestamp("us"))
    if kind == "timestamptz":
        return pa.array(values, type=pa.int64()).cast(pa.timestamp("us", tz="UTC"))
    if kind == "time":
        return pa.array(values, type=pa.int64()).cast(pa.time64("us"))
    types = {"int16": pa.int16(), "int32": pa.int32(), "int64": pa.int64(),
             "float32": pa.float32(), "float64": pa.float64(), "bool": pa.bool_(),
             "int8": pa.int8(), "string": pa.string(), "binary": pa.binary()}
    return pa.array(values, type=types[kind])


class DatabaseSource:
    """A table read through one connection, opened on first use; :meth:`close` ends it.

    A subclass says how to connect (:meth:`_open`) and how a column is read
    (:meth:`column_plan`)."""

    kind = "database"
    product = "the database"  # name shown in messages
    is_database = True
    allows_views = True
    json_types: tuple[str, ...] = ()  # column types whose text, as read, is JSON
    exact_text: str | None = None  # SQL that groups text by its exact characters
    check_counts = False  # compare the rows read with count(*) and the scan's counts
    masking_can_be_hidden = False  # a user may be unable to see that values are masked

    def __init__(self) -> None:
        self._side = None
        self._reads: list[ColumnRead] | None = None

    @property
    def label(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    @staticmethod
    def column_plan(name: str, db_type: str) -> ColumnRead:  # pragma: no cover - abstract
        raise NotImplementedError

    def _open(self):  # pragma: no cover - abstract
        raise NotImplementedError

    # -- connection ----------------------------------------------------------------------
    def side(self):
        """The engine side (one connection, opened once)."""
        if self._side is None:
            from lakesift.engine.sides import SideError

            try:
                self._side = self._open()
            except SideError as e:
                from lakesift.core import DiffError

                raise DiffError(redact_error(str(e))) from None
        return self._side

    def close(self) -> None:
        if self._side is not None:
            try:
                self._side.end_pass()
            finally:
                self._side.close()
                self._side = None
                self._reads = None

    def not_verified(self) -> list[dict[str, str]]:
        """What the rows read so far rest on that the user stated and lake-sift could not check:
        ``{"what", "text"}`` each. Ask before :meth:`close`."""
        return []

    def same_server(self, other: Any) -> bool:
        """Whether both sides can share one snapshot."""
        return False

    # -- schema --------------------------------------------------------------------------
    def _catalog(self) -> list[tuple[str, str]]:
        from lakesift.engine.sides import SideError

        try:
            return self.side().columns()
        except SideError as e:
            from lakesift.core import DiffError

            raise DiffError(redact_error(str(e))) from None

    def column_reads(self) -> list[ColumnRead]:
        """The columns and how each is read, from the catalog when first asked (before any
        pass); :meth:`verify_columns` checks them again inside the pass."""
        if self._reads is None:
            self._reads = [self.column_plan(n, t) for n, t in self._catalog()]
        return self._reads

    def verify_columns(self) -> None:
        """Inside a pass (the table locked, the snapshot taken): DiffError when the columns or
        their types are no longer those the comparison was planned with."""
        if self._reads is None:
            return
        now = self._catalog()
        if now != [(c.name, c.db_type) for c in self._reads]:
            from lakesift.core import DiffError

            raise DiffError(f"the columns of {self.label} changed while lake-sift was reading "
                            "them (a column was added, dropped or retyped); run the comparison "
                            "again")

    def duckdb_schema(self) -> dict[str, str]:
        """Column -> the DuckDB type it is read as; a type with no exact counterpart keeps
        its own type name (such a column can be shown, not compared)."""
        return {c.name: c.duck_type or c.db_type for c in self.column_reads()}

    def read_json_as_text(self, columns: Sequence[str]) -> None:
        """Read those of ``columns`` that have one of ``json_types`` as their text, for a
        comparison that knows they hold JSON (``--json-columns``). Others stay as they are."""
        if columns:
            self._reads = [
                replace(c, duck_type="VARCHAR", reason=None)
                if c.name in columns and c.db_type in self.json_types else c
                for c in self.column_reads()
            ]

    # -- reading -------------------------------------------------------------------------
    def refuse_inexact(self, compared: Sequence[str]) -> None:
        """DiffError naming every column of ``compared`` that cannot be read exactly."""
        from lakesift.core import DiffError

        reads = {c.name: c for c in self.column_reads()}
        refused = [reads[c] for c in compared if c in reads and not reads[c].exact]
        if refused:
            raise DiffError(refusal(refused, self.product, self.allows_views))

    def fetch(self, con: "duckdb.DuckDBPyConnection", table: str, columns: Sequence[str] | None,
              where: str | None = None) -> int:
        """Read the rows (all, or those matching ``where``, SQL on this side) into DuckDB table
        ``table``; the side must be in a pass. A column without an exact type is read as its
        text (for display); callers refuse such columns where they are compared."""
        from lakesift._sql import quote_identifier as dq
        from lakesift.core import DiffError

        reads = {c.name: c for c in self.column_reads()}
        names = list(columns) if columns is not None else list(reads)
        plan = [reads[c] for c in names]
        side = self.side()
        defs = ", ".join(f"{dq(c.name)} {c.duck_type or 'VARCHAR'}" for c in plan)
        con.execute(f"CREATE OR REPLACE TABLE {dq(table)} ({defs})")
        if not plan:
            return 0
        sql = f"SELECT {', '.join(c.select for c in plan)} FROM {side.source_sql()}"
        if where:
            sql += f" WHERE {where}"
        casts = ", ".join(f"CAST(c{i} AS {c.duck_type or 'VARCHAR'})" for i, c in enumerate(plan))
        total = 0
        import pyarrow as pa

        from lakesift.engine.sides import SideError

        try:
            for rows in side.stream(sql, batch_rows=_FETCH_BATCH):
                arrays = []
                for i, c in enumerate(plan):
                    try:
                        arrays.append(arrow_array(c.arrow, c.duck_type, [r[i] for r in rows]))
                    except (pa.ArrowException, TypeError, ValueError, OverflowError):
                        raise DiffError(
                            f"column {c.name!r} ({c.db_type}) holds a value that {c.duck_type} "
                            "cannot hold exactly (such as NaN or Infinity in a numeric column); "
                            "it cannot be compared") from None
                batch = pa.Table.from_arrays(arrays, names=[f"c{i}" for i in range(len(plan))])
                con.register("__lsr_db_batch", batch)
                try:
                    con.execute(f"INSERT INTO {dq(table)} SELECT {casts} FROM __lsr_db_batch")
                finally:
                    con.unregister("__lsr_db_batch")
                total += len(rows)
        except SideError as e:
            raise DiffError(f"reading from {self.product} failed: "
                            + redact_error(str(e).strip().splitlines()[0] if str(e).strip()
                                           else type(e).__name__)) from None
        return total

    def count_rows(self) -> int | None:
        """``count(*)`` of the table in the current pass, or None for a source whose reads
        cannot be cut short without an error (nothing to check then)."""
        if not self.check_counts:
            return None
        from lakesift.core import DiffError
        from lakesift.engine.sides import SideError

        try:
            return self.side().count_rows()
        except SideError as e:
            raise DiffError(redact_error(str(e))) from None

    def check_rows(self, got: int, expected: int | None) -> None:
        """DiffError when a read returned another number of rows than the table holds: a result
        cut short by a limit would otherwise look like missing rows, or like none missing."""
        if expected is not None and got != expected:
            from lakesift.core import DiffError

            raise DiffError(f"{self.label} returned {got} row(s) where {expected} were expected; "
                            "the result was cut short or the table changed, so it cannot be "
                            "compared")

    def confirm(self) -> None:
        """After the last read of a pass: DiffError when what the reads relied on (the table,
        its columns, no hidden rows or masked values) no longer holds."""
        from lakesift.core import DiffError
        from lakesift.engine.sides import SideError

        try:
            self.side().confirm()
        except SideError as e:
            raise DiffError(redact_error(str(e))) from None

    def to_relation(self, con: "duckdb.DuckDBPyConnection", *,
                    columns: Sequence[str] | None = None) -> "duckdb.DuckDBPyRelation":
        """Every row, read in one read-only snapshot transaction. Columns named in ``columns``
        must have an exact type."""
        side = self.side()
        name = f"__lsr_db_{id(self)}"
        if columns is not None:
            self.refuse_inexact(columns)
        side.begin_pass()
        try:
            self.verify_columns()
            total = self.count_rows()
            self.check_rows(self.fetch(con, name, columns), total)
            self.confirm()
        finally:
            side.end_pass()
        return con.table(name)


def refusal(reads: Sequence[ColumnRead], product: str, views: bool = True) -> str:
    parts = [f"{c.name!r} ({c.reason})" for c in reads]
    names = ",".join(c.name for c in reads)
    return (f"cannot compare column(s) read from {product} exactly: " + "; ".join(parts)
            + f". Leave them out with --exclude {names}"
            + (", or compare a view that casts them to a supported type." if views else "."))
