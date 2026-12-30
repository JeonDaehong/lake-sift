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
from typing import Any

from .database import (
    ColumnRead,
    DatabaseSource,
    SpecError,
    looks_like_connection,
    parse_identifier,
    split_service,
)

PREFIX = "postgres:"
_TIME = re.compile(r"^time(\(\d\))? without time zone$")
_DECIMAL = re.compile(r"^DECIMAL\((\d+),(\d+)\)$")


class PostgresSpecError(SpecError):
    pass


def parse_spec(rest: str) -> tuple[str | None, str, str]:
    """``[service/][schema.]table`` -> (service or None, schema, table).

    A connection string is refused: host, user and password belong in the environment, the
    service file or the password file."""
    if looks_like_connection(rest):
        raise PostgresSpecError(
            "a postgres: operand names a table, not a connection; put connection details in the "
            "PG* environment variables, a service file (pg_service.conf) or the password file "
            "(.pgpass), and name the service as postgres:<service>/<schema>.<table>")
    try:
        service, body = split_service(rest, "service")
        first, pos = parse_identifier(body, 0)
        if pos == len(body):
            return service, "public", first
        if body[pos] != ".":
            raise SpecError("expected <schema>.<table>")
        second, pos = parse_identifier(body, pos + 1)
        if pos != len(body):
            raise SpecError("expected <schema>.<table>")
    except SpecError as e:
        raise PostgresSpecError(str(e)) from None
    return service, first, second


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


class PostgresSource(DatabaseSource):
    """A PostgreSQL table or view. Opens one connection on first use; :meth:`close` ends it."""

    kind = "postgres"
    product = "PostgreSQL"
    json_types = ("json", "jsonb")
    exact_text = '{} COLLATE "C"'  # a column's own collation may see two texts as one
    column_plan = staticmethod(column_plan)

    def __init__(self, table: str, *, schema: str = "public", service: str | None = None) -> None:
        super().__init__()
        self.table, self.schema, self.service = table, schema, service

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

    def _open(self):
        from lakesift.engine.sides import PostgresSide

        kwargs = {"service": self.service} if self.service else {}
        return PostgresSide("", self.table, schema=self.schema, label=self.label,
                            connect_kwargs=kwargs)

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
