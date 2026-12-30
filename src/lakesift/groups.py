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

"""Row counts of both sides per day or value of one column (`diff(group_by=...)`).

They say where rows are missing (one day was loaded half) and which days have no rows on either
side. They are information only: they never change what counts as different.

Dates and timestamps are counted per day, in UTC; integers and text per value. A database whose rows
are not all read counts inside the same snapshot the comparison reads.
"""

from __future__ import annotations

import datetime as _dt
from typing import Any

from lakesift import rules
from lakesift._sql import quote_identifier as _q
from lakesift.core import DiffError

MAX_GROUPS = 100_000  # in one side; more is not a summary
_ROWS_KEPT, _RANGES_KEPT = 1000, 100
_DAY_US = 86_400_000_000


def kind(duck_type: str | None) -> str | None:
    """"day", "integer", "text", or None for a type that cannot be grouped."""
    t = (duck_type or "").upper()
    if t == "DATE" or t.startswith("TIMESTAMP"):
        return "day"
    if t == "VARCHAR":
        return "text"
    return "integer" if rules.num_kind(t) in ("int64", "int128") else None


def check(column: str, compared: list[str], types: dict[str, dict[str, str]]) -> None:
    """DiffError when the rows cannot be counted by ``column``."""
    if column not in compared:
        raise DiffError(f"group-by names {column!r}, which is not a compared column of both sides")
    for side, schema in types.items():
        if kind(schema[column]) is None:
            raise DiffError(f"group-by: column {column!r} on the {side} is {schema[column]}; it must "
                            "be a date, a timestamp, an integer or text")


def _too_many(column: str, found: int) -> None:
    if found > MAX_GROUPS:
        raise DiffError(f"group-by: column {column!r} has more than {MAX_GROUPS:,} different values")


def count_view(con: Any, view: str, column: str, duck_type: str) -> dict[str | None, int]:
    expr = f"CAST(CAST({_q(column)} AS TIMESTAMP) AS DATE)" if kind(duck_type) == "day" else _q(column)
    rows = con.execute(f"SELECT CAST(g AS VARCHAR), n FROM (SELECT {expr} AS g, count(*) AS n FROM {view} "
                       f"GROUP BY 1 LIMIT {MAX_GROUPS + 1})").fetchall()
    _too_many(column, len(rows))
    return {g: int(n) for g, n in rows}


def count_database(con: Any, source: Any, column: str) -> dict[str | None, int]:
    """The same inside a database, in its current pass."""
    from lakesift.engine.sides import SideError
    from lakesift.redact import redact_error

    read = next(c for c in source.column_reads() if c.name == column)
    what = kind(read.duck_type)
    expr = "g"
    if what == "day" and read.arrow != "date":  # microseconds since 1970, down to midnight
        expr = f"(g - ((g % {_DAY_US}) + {_DAY_US}) % {_DAY_US})"
    elif what == "text":
        if source.exact_text is None:
            raise DiffError(f"group-by: text of {source.product} cannot be counted exactly; use a date, "
                            "timestamp or integer column")
        expr = source.exact_text.format("g")
    side = source.side()
    try:
        rows = side.run(f"SELECT {expr} AS v, count(*) AS n FROM (SELECT {read.select} AS g FROM "
                        f"{side.source_sql()}) s GROUP BY 1 LIMIT {MAX_GROUPS + 1}", scan=True)
    except SideError as e:
        raise DiffError(f"group-by: {source.product} could not count the rows: "
                        + redact_error(str(e).splitlines()[0] if str(e) else "")) from None
    _too_many(column, len(rows))
    if what != "day":
        return {None if g is None else str(g): int(n) for g, n in rows}
    days = {g: int(g) // (1 if read.arrow == "date" else _DAY_US) for g, _ in rows if g is not None}
    # Named by DuckDB, as the days of a file are.
    names = dict(con.execute("SELECT d, CAST(DATE '1970-01-01' + CAST(d AS INTEGER) AS VARCHAR) "
                             "FROM (SELECT unnest(CAST(? AS BIGINT[])) AS d)", [sorted(set(days.values()))]
                             ).fetchall()) if days else {}
    return {None if g is None else names[days[g]]: int(n) for g, n in rows}


def summarize(column: str, left: dict, right: dict, days: bool) -> dict[str, Any]:
    """What the reports show. ``days``: both sides are dates or timestamps."""
    names = sorted(set(left) | set(right), key=lambda g: (g is None, g or ""))
    rows = [{"value": g, "left": left.get(g, 0), "right": right.get(g, 0)}
            for g in names if left.get(g, 0) != right.get(g, 0)]
    out: dict[str, Any] = {"column": column, "by": "day" if days else "value", "groups": len(names),
                           "differing": len(rows), "rows": rows[:_ROWS_KEPT], "empty_days": None}
    if days:
        out["empty_days"] = _empty_days(names)
    return out


def _empty_days(names: list[str | None]) -> dict[str, Any]:
    known = []
    for g in names:
        try:
            known.append(_dt.date.fromisoformat(g or ""))
        except ValueError:
            pass  # NULL, infinity, or a year Python has no date for
    known.sort()
    one = _dt.timedelta(days=1)
    gaps = [(a + one, b - one) for a, b in zip(known, known[1:]) if (b - a).days > 1]
    return {"count": sum((b - a).days + 1 for a, b in gaps),
            "ranges": [[a.isoformat(), b.isoformat()] for a, b in gaps[:_RANGES_KEPT]]}
