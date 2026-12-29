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

"""PostgreSQL table or view as a diff source (``postgres:[service/][schema.]table``).

The connection comes from libpq's standard places only: the ``PG*`` environment variables
(``PGHOST``, ``PGPORT``, ``PGDATABASE``, ``PGUSER``, ``PGPASSWORD``, ``PGSSLMODE``, ...), the
service file (``pg_service.conf``, named by ``service/``) and the password file (``.pgpass``).
The operand names a table, never a connection string, so a password never has to be typed on a
command line. Sessions and transactions are read-only.

How rows are read:

* ``--engine bucket`` (the default when a side is a database): the bucket scan runs inside
  PostgreSQL, in one ``REPEATABLE READ READ ONLY`` transaction; then, in the same transaction,
  only the rows of the buckets whose checksums differ are read and compared exactly.
* ``--engine sql``: every row is read in one such transaction and compared in DuckDB.

Each compared column is read as a DuckDB type that holds every value exactly (see
:func:`column_plan`). A type without one is refused, naming the column and the reason; it can be
left out with ``--exclude``. Integers, ``numeric(p,s)`` up to 38 digits, ``real``, ``double
precision``, ``boolean``, text types, ``date``, ``timestamp``, ``timestamptz``, ``time``,
``uuid`` and ``bytea`` are read.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Sequence

from lakesift.redact import redact_error

if TYPE_CHECKING:
    import duckdb

PREFIX = "postgres:"
_SERVICE = re.compile(r"^[A-Za-z0-9_.\-]+$")
_TIME = re.compile(r"^time(\(\d\))? without time zone$")
_DECIMAL = re.compile(r"^DECIMAL\((\d+),(\d+)\)$")
# Rows per round trip when reading differing buckets.
_FETCH_BATCH = 20_000


class PostgresSpecError(ValueError):
    pass


def _parse_ident(text: str, pos: int) -> tuple[str, int]:
    """One identifier at ``text[pos:]``: "quoted" (with "" inside) kept as written, bare
    folded to lower case as PostgreSQL does. Returns (name, position after it)."""
    if pos < len(text) and text[pos] == '"':
        out, i = [], pos + 1
        while True:
            j = text.find('"', i)
            if j < 0:
                raise PostgresSpecError("unterminated quoted name")
            out.append(text[i:j])
            if j + 1 < len(text) and text[j + 1] == '"':
                out.append('"')
                i = j + 2
                continue
            name = "".join(out)
            if not name:
                raise PostgresSpecError("empty quoted name")
            return name, j + 1
    i = pos
    while i < len(text) and text[i] not in '."/':
        i += 1
    name = text[pos:i]
    if not name:
        raise PostgresSpecError("empty name")
    if not re.fullmatch(r"[A-Za-z_\x80-\U0010ffff][A-Za-z0-9_$\x80-\U0010ffff]*", name):
        raise PostgresSpecError(f"{name!r} is not a plain name; put it in double quotes")
    return name.lower(), i


def parse_spec(rest: str) -> tuple[str | None, str, str]:
    """``[service/][schema.]table`` -> (service or None, schema, table).

    A connection string is refused: host, user and password belong in the environment, the
    service file or the password file."""
    if "://" in rest or "@" in rest.split("/", 1)[0] or re.search(r"(^|\s)\w+\s*=", rest):
        raise PostgresSpecError(
            "a postgres: operand names a table, not a connection; put connection details in the "
            "PG* environment variables, a service file (pg_service.conf) or the password file "
            "(.pgpass), and name the service as postgres:<service>/<schema>.<table>")
    service = None
    body = rest
    slash, quote = rest.find("/"), rest.find('"')
    if slash >= 0 and (quote < 0 or slash < quote):
        service, body = rest[:slash], rest[slash + 1:]
        if not _SERVICE.match(service):
            raise PostgresSpecError("a service name holds only letters, digits, '_', '.' and '-'")
    first, pos = _parse_ident(body, 0)
    if pos == len(body):
        return service, "public", first
    if body[pos] != ".":
        raise PostgresSpecError("expected <schema>.<table>")
    second, pos = _parse_ident(body, pos + 1)
    if pos != len(body):
        raise PostgresSpecError("expected <schema>.<table>")
    return service, first, second


@dataclass(frozen=True)
class ColumnRead:
    """How one PostgreSQL column is read into DuckDB."""

    name: str
    pg_type: str
    duck_type: str | None  # None: no exact DuckDB type (``reason`` says why)
    select: str  # SQL on the PostgreSQL side (identifiers quoted)
    arrow: str  # how the fetched Python values become an Arrow array
    reason: str | None = None
    note: str | None = None

    @property
    def exact(self) -> bool:
        return self.duck_type is not None


def column_plan(name: str, pg_type: str) -> ColumnRead:
    """How column ``name`` of PostgreSQL type ``pg_type`` (``format_type`` text) is read.

    Everything goes through forms that are exact and print alike on both engines: dates as days
    since 1970, timestamps and times as microseconds (the same expressions as the bucket scan),
    ``real`` widened to ``double precision`` (exact), ``uuid`` as text, numbers as their full
    text. ``character(n)`` is read without its padding, as PostgreSQL compares it."""
    from lakesift.engine.dialects import PostgresDialect

    d = PostgresDialect()
    q = d.quote(name)
    t = pg_type.strip().lower()
    rt = d.rule_type(pg_type)
    epoch_us = f"CAST(EXTRACT(EPOCH FROM {q}) * 1000000 AS bigint)"
    simple = {
        "SMALLINT": (q, "int16"), "INTEGER": (q, "int32"), "BIGINT": (q, "int64"),
        "DOUBLE": (q, "float64"), "FLOAT": (f"CAST({q} AS double precision)", "float32"),
        "BOOLEAN": (q, "bool"), "VARCHAR": (f"CAST({q} AS text)", "string"),
        "DATE": (f"({q} - DATE '1970-01-01')", "date"),
        "TIMESTAMP": (epoch_us, "timestamp"), "TIMESTAMP WITH TIME ZONE": (epoch_us, "timestamptz"),
        "UUID": (f"CAST({q} AS text)", "string"), "BLOB": (q, "binary"),
    }
    if rt in simple:
        sel, arrow = simple[rt]
        note = None
        if t.startswith("character(") or t in ("character", "bpchar"):
            note = "character(n): read without trailing spaces, as PostgreSQL compares it"
        return ColumnRead(name, pg_type, rt, sel, arrow, note=note)
    m = _DECIMAL.match(rt)
    if m:
        p, s = int(m.group(1)), int(m.group(2))
        if p <= 38 and s <= p:
            return ColumnRead(name, pg_type, rt, q, "decimal")
        return ColumnRead(name, pg_type, None, f"CAST({q} AS text)", "string",
                          reason=f"{pg_type} holds more digits than DuckDB's DECIMAL (38)")
    if rt == "NUMERIC":
        return ColumnRead(name, pg_type, None, f"CAST({q} AS text)", "string",
                          reason="numeric without a declared precision and scale has no exact "
                                 "fixed type to compare it in")
    if _TIME.match(t):
        return ColumnRead(name, pg_type, "TIME", epoch_us, "time")
    return ColumnRead(name, pg_type, None, f"CAST({q} AS text)", "string",
                      reason=f"PostgreSQL type {pg_type} has no exact counterpart in the "
                             "comparison rules")


def _arrow_array(kind: str, duck_type: str | None, values: list[Any]):
    import pyarrow as pa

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
             "string": pa.string(), "binary": pa.binary()}
    return pa.array(values, type=types[kind])


class PostgresSource:
    """A PostgreSQL table or view. Opens one connection on first use; :meth:`close` ends it."""

    kind = "postgres"
    is_database = True

    def __init__(self, table: str, *, schema: str = "public", service: str | None = None) -> None:
        self.table, self.schema, self.service = table, schema, service
        self._side = None
        self._reads: list[ColumnRead] | None = None

    @classmethod
    def from_spec(cls, rest: str) -> "PostgresSource":
        service, schema, table = parse_spec(rest)
        return cls(table, schema=schema, service=service)

    @property
    def label(self) -> str:
        from lakesift.engine.dialects import PostgresDialect

        d = PostgresDialect()
        return (f"postgres:{self.service + '/' if self.service else ''}"
                f"{d.quote(self.schema)}.{d.quote(self.table)}")

    # -- connection ----------------------------------------------------------------------
    def side(self):
        """The engine side (one connection, opened once)."""
        if self._side is None:
            from lakesift.engine.sides import PostgresSide, SideError

            kwargs = {"service": self.service} if self.service else {}
            try:
                self._side = PostgresSide("", self.table, schema=self.schema, label=self.label,
                                          connect_kwargs=kwargs)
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

    def same_server(self, other: Any) -> bool:
        return (isinstance(other, PostgresSource) and other._side is not None
                and self._side is not None
                and self.side().server_identity() == other.side().server_identity())

    def version_stamp(self) -> dict:
        """What pins the rows this source reads: the one snapshot of its transaction (the scan
        and the read share it). A write made meanwhile is not seen, so there is no version to
        compare afterwards."""
        return {"kind": "postgres", "read": "in one transaction",
                "checked_by": "one REPEATABLE READ snapshot"}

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
            self._reads = [column_plan(n, t) for n, t in self._catalog()]
        return self._reads

    def verify_columns(self) -> None:
        """Inside a pass (the table locked, the snapshot taken): DiffError when the columns or
        their types are no longer those the comparison was planned with."""
        if self._reads is None:
            return
        now = self._catalog()
        if now != [(c.name, c.pg_type) for c in self._reads]:
            from lakesift.core import DiffError

            raise DiffError(f"the columns of {self.label} changed while lake-sift was reading "
                            "them (a column was added, dropped or retyped); run the comparison "
                            "again")

    def duckdb_schema(self) -> dict[str, str]:
        """Column -> the DuckDB type it is read as; a type with no exact counterpart keeps
        its PostgreSQL name (such a column can be shown, not compared)."""
        return {c.name: c.duck_type or c.pg_type for c in self.column_reads()}

    def read_json_as_text(self, columns: Sequence[str]) -> None:
        """Read these ``json``/``jsonb`` columns as their text, for a comparison that knows they
        hold JSON (``--json-columns``). Other types stay as they are."""
        self._reads = [
            replace(c, duck_type="VARCHAR", reason=None)
            if c.name in columns and c.pg_type in ("json", "jsonb") else c
            for c in self.column_reads()
        ] if columns else self._reads

    # -- reading -------------------------------------------------------------------------
    def refuse_inexact(self, compared: Sequence[str]) -> None:
        """DiffError naming every column of ``compared`` that cannot be read exactly."""
        from lakesift.core import DiffError

        reads = {c.name: c for c in self.column_reads()}
        refused = [reads[c] for c in compared if c in reads and not reads[c].exact]
        if refused:
            raise DiffError(refusal(refused))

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
        import psycopg
        import pyarrow as pa

        from lakesift.engine.sides import SideError

        try:
            for rows in side.stream(sql, batch_rows=_FETCH_BATCH):
                arrays = []
                for i, c in enumerate(plan):
                    try:
                        arrays.append(_arrow_array(c.arrow, c.duck_type, [r[i] for r in rows]))
                    except (pa.ArrowException, TypeError, ValueError, OverflowError):
                        raise DiffError(
                            f"column {c.name!r} ({c.pg_type}) holds a value that {c.duck_type} "
                            "cannot hold exactly (such as NaN or Infinity in a numeric column); "
                            "it cannot be compared") from None
                batch = pa.Table.from_arrays(arrays, names=[f"c{i}" for i in range(len(plan))])
                con.register("__lsr_pg_batch", batch)
                try:
                    con.execute(f"INSERT INTO {dq(table)} SELECT {casts} FROM __lsr_pg_batch")
                finally:
                    con.unregister("__lsr_pg_batch")
                total += len(rows)
        except (psycopg.Error, SideError) as e:
            raise DiffError("reading from PostgreSQL failed: "
                            + redact_error(str(e).strip().splitlines()[0] if str(e).strip()
                                           else type(e).__name__)) from None
        return total

    def to_relation(self, con: "duckdb.DuckDBPyConnection", *,
                    columns: Sequence[str] | None = None) -> "duckdb.DuckDBPyRelation":
        """Every row, read in one read-only snapshot transaction. Columns named in ``columns``
        must have an exact type."""
        side = self.side()
        name = f"__lsr_pg_{id(self)}"
        if columns is not None:
            self.refuse_inexact(columns)
        side.begin_pass()
        try:
            self.verify_columns()
            self.fetch(con, name, columns)
        finally:
            side.end_pass()
        return con.table(name)


def refusal(reads: Sequence[ColumnRead]) -> str:
    parts = [f"{c.name!r} ({c.reason})" for c in reads]
    names = ",".join(c.name for c in reads)
    return ("cannot compare column(s) read from PostgreSQL exactly: " + "; ".join(parts)
            + f". Leave them out with --exclude {names}, or compare a view that casts them to "
            "a supported type.")
