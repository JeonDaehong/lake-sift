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

"""diff result types.

`DiffResult` can be built in two ways:

1. **eager** — pass plain sequences (lists, etc.) for `added`/`removed`/`changed_cells`.
   For small results, tests, and simple library use. Counts come from `len()`.
2. **streaming** — what `diff()` uses. Pass a zero-argument callable that returns a
   fresh iterator (a generator factory) for those arguments, give the counts via
   `counts=`, and hand the live DuckDB connection via `resource=`. Rows/cells are not
   materialized in memory; each access streams them through a cursor.

In streaming mode the connection must be closed, so using it as a context manager is
recommended::

    with diff(left, right, key=["id"]) as result:
        print(result.summary())
        for row in result.added:
            ...
"""

from __future__ import annotations

import datetime as _dt

import json as _json
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Iterator, Sequence, Union

# Either a (re-iterable) sequence, or a callable that returns a fresh iterator.
_Rows = Union[Sequence[Any], Callable[[], Iterator[Any]]]


def _fresh(src: _Rows) -> Iterator[Any]:
    """Call the source if it is a callable (fresh iterator); otherwise iter() it."""
    return src() if callable(src) else iter(src)


def _finite(obj: Any) -> Any:
    """Replace non-finite floats with the strings "NaN" / "Infinity" / "-Infinity".

    Bare NaN/Infinity tokens are not JSON (RFC 8259) and jq and most parsers reject them,
    so `--json` output would be unreadable whenever a float column held one.
    """
    if isinstance(obj, float):
        if obj != obj:
            return "NaN"
        if obj in (float("inf"), float("-inf")):
            return "Infinity" if obj > 0 else "-Infinity"
        return obj
    if isinstance(obj, dict):
        return {k: _finite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_finite(v) for v in obj]
    return obj


CALENDAR_NOTE = "possible Julian/Gregorian calendar shift"

# The first day of the Gregorian calendar. Earlier dates are where a writer using the Julian
# calendar and a reader using the proleptic Gregorian one disagree by a few days.
_GREGORIAN_START = _dt.date(1582, 10, 15)


def _julian_to_gregorian(d: "_dt.date") -> "_dt.date | None":
    """The proleptic Gregorian date of the day labelled `d` in the Julian calendar."""
    a = (14 - d.month) // 12
    y = d.year + 4800 - a
    m = d.month + 12 * a - 3
    jdn = d.day + (153 * m + 2) // 5 + 365 * y + y // 4 - 32083
    try:
        return _dt.date.fromordinal(jdn - 1721425)
    except (ValueError, OverflowError):
        return None


def calendar_note(old: Any, new: Any) -> str | None:
    """CALENDAR_NOTE when two dates (or timestamps with the same time of day) before
    1582-10-15 are apart by exactly the Julian/Gregorian gap of that date, else None.

    It is only a possibility: a real change can land on the same gap by chance.
    """
    if type(old) is not type(new) or not isinstance(old, _dt.date):
        return None
    if isinstance(old, _dt.datetime):
        if old.timetz() != new.timetz():
            return None
        old, new = old.date(), new.date()
    if min(old, new) >= _GREGORIAN_START:
        return None
    if _julian_to_gregorian(old) == new or _julian_to_gregorian(new) == old:
        return CALENDAR_NOTE
    return None


class ExactText(str):
    """A value carried as DuckDB's text because Python's type would drop digits.

    TIMESTAMP_NS and TIME_NS values (Python's datetime and time stop at microseconds).
    Outputs print it as plain text, without quotes; JSON writes it as a string.
    """

    __slots__ = ()


def json_dumps(obj: Any, **kwargs: Any) -> str:
    """Strict JSON: non-finite floats as strings, other non-JSON values via str()."""
    return _json.dumps(_finite(obj), default=str, ensure_ascii=False, allow_nan=False, **kwargs)


# --- JSON object shapes (shared by to_dict and the streaming write_json) ---
def _schema_change_obj(c: "SchemaChange") -> dict[str, Any]:
    return {"column": c.column, "kind": c.kind, "old_type": c.old_type, "new_type": c.new_type}


def _cell_obj(c: "CellChange") -> dict[str, Any]:
    obj = {"key": c.key, "column": c.column, "old": c.old, "new": c.new}
    return {**obj, "note": c.note} if c.note else obj


def _masked_cell_obj(c: "CellChange") -> dict[str, Any]:
    from lakesift.redact import mask_value

    obj = {"key": c.key, "column": c.column, "old": mask_value(c.old), "new": mask_value(c.new)}
    return {**obj, "note": c.note} if c.note else obj


def _col_count_obj(t: tuple[str, int]) -> dict[str, Any]:
    return {"column": t[0], "count": t[1]}


@dataclass(frozen=True)
class SchemaChange:
    """A single schema delta."""

    column: str
    kind: str  # "added" | "removed" | "type_changed"
    old_type: str | None = None
    new_type: str | None = None


@dataclass(frozen=True)
class CellChange:
    """A cell whose key exists on both sides but whose value changed."""

    key: dict[str, Any]
    column: str
    old: Any
    new: Any
    # Set when the change may not be a change of data (see CALENDAR_NOTE).
    note: str | None = None


class DiffResult:
    """Output of the diff core. Consumed by the CLI/renderers.

    `added`/`removed`/`changed_cells` are **properties** that return a fresh iterator
    on every access. In streaming mode each access reopens a cursor (avoiding full
    materialization). Therefore `len()`/indexing cannot be used directly: use
    `summary()` for counts and `list(...)` for the full list.
    """

    def __init__(
        self,
        key: list[str],
        schema_changes: Sequence[SchemaChange] | None = None,
        added: _Rows = (),
        removed: _Rows = (),
        changed_cells: _Rows = (),
        changed_rows: int = 0,
        *,
        changed_by_column: Sequence[tuple[str, int]] | None = None,
        counts: dict[str, int] | None = None,
        resource: Any = None,
        engine: dict[str, Any] | None = None,
        input_check: Callable[[], dict[str, Any]] | None = None,
        explain: Callable[[], Any] | None = None,
        left_out: Sequence[dict[str, Any]] = (),
        changed_after: _Rows = (),
        row_counts: Callable[[], tuple[int, int]] | None = None,
        groups: Callable[[], dict[str, Any] | None] | None = None,
        not_verified: Sequence[dict[str, str]] = (),
    ) -> None:
        self.key = list(key)
        self.schema_changes: list[SchemaChange] = list(schema_changes or [])
        self._added = added
        self._removed = removed
        self._changed_cells = changed_cells
        self.changed_rows = changed_rows
        # Changed-cell counts descending (col, count). Columns with 0 are excluded.
        self.changed_by_column: list[tuple[str, int]] = list(changed_by_column or [])
        self._counts = counts or {}
        self._resource = resource  # owned DuckDB connection (responsible for closing it)
        # Which engine ran ("used"), which was asked for, and why they differ ("reason").
        self.engine: dict[str, Any] = dict(engine or {"requested": "sql", "used": "sql", "reason": None})
        self._input_check = input_check
        self._explain = explain
        self._explanations: Any = None
        # What each option left out or counted as equal: {"option", "what", "count", "text", ...}.
        # One entry per option given, also when its count is 0.
        self.left_out: list[dict[str, Any]] = list(left_out)
        # What the result rests on that the user stated and lake-sift could not check:
        # {"side", "what", "text"}. Empty unless an option allowed it.
        self.not_verified: list[dict[str, str]] = list(not_verified)
        self._changed_after = changed_after
        self._row_counts = row_counts
        self._groups = groups

    @property
    def changed_after(self) -> Iterator[dict[str, Any]]:
        """The keys `changed_after` set aside whose rows differ, as ``{"key": {...}, "status":
        "changed" | "only_left" | "only_right"}``. They are not in the summary or `is_empty()`."""
        return _fresh(self._changed_after)

    def left_something_out(self) -> bool:
        """Whether an option left out or counted as equal anything at all."""
        return any(i["count"] for i in self.left_out if i["what"] != "renamed")

    @property
    def explanations(self) -> Any:
        """Possible causes of the differences (`lakesift.explain.Explanations`), worked out on
        first access; None when this result read no data. They change neither the counts nor
        `is_empty()`."""
        if self._explanations is None and self._explain is not None:
            self._explanations = self._explain()
        return self._explanations

    def _explanations_obj(self, show_values: bool) -> dict[str, Any] | None:
        found = self.explanations
        return None if found is None else found.to_obj(show_values)

    @property
    def groups(self) -> dict[str, Any] | None:
        """Row counts per day or value of `group_by`: ``{"column", "by": "day" | "value", "groups",
        "differing", "rows": [{"value", "left", "right"}], "empty_days": {"count", "ranges"}}``.
        ``rows`` has the groups whose counts differ (the first 1,000), ``empty_days`` the days between
        the first and the last that have no row on either side. None without `group_by`. The values
        are shown as they are, so do not group by personal data."""
        return self._groups() if self._groups is not None else None

    def row_counts(self) -> tuple[int, int] | None:
        """How many rows of the left and the right side were compared, after the options that
        leave rows out; None when this result read no data. May read the inputs once more."""
        if self._row_counts is None:
            return None
        left, right = self._row_counts()
        return int(left), int(right)

    def check_inputs(self) -> dict[str, Any] | None:
        """Whether an input changed while it was compared: ``{"status": "unchanged" |
        "changed" | "unchecked", "left": {...}, "right": {...}}``, or None when this result read
        no data. Call it after reading the result; "changed" means the result may mix two
        versions of an input and must not be trusted."""
        return self._input_check() if self._input_check is not None else None

    # --- lazy accessors (fresh on every access) ---
    @property
    def added(self) -> Iterator[dict[str, Any]]:
        return _fresh(self._added)

    @property
    def removed(self) -> Iterator[dict[str, Any]]:
        return _fresh(self._removed)

    @property
    def changed_cells(self) -> Iterator[CellChange]:
        return _fresh(self._changed_cells)

    # --- counts (eager) ---
    def _count(self, name: str, src: _Rows) -> int:
        if name in self._counts:
            return self._counts[name]
        if callable(src):  # streaming source with a missing count -> bug
            raise RuntimeError(f"streaming source '{name}' has no count.")
        return len(src)

    def summary(self) -> dict[str, int]:
        return {
            "added": self._count("added", self._added),
            "removed": self._count("removed", self._removed),
            "changed": self.changed_rows,
            "changed_cells": self._count("changed_cells", self._changed_cells),
            "schema_changes": len(self.schema_changes),
        }

    def is_empty(self) -> bool:
        """True when there is no difference at all (the most common CI check)."""
        return (
            not self.schema_changes
            and self._count("added", self._added) == 0
            and self._count("removed", self._removed) == 0
            and self._count("changed_cells", self._changed_cells) == 0
        )

    # --- serialization ---
    def _row_obj(self, show_values: bool) -> Callable[[Any], Any]:
        if show_values:
            return lambda r: r
        from lakesift.redact import key_only

        return lambda r: key_only(r, self.key)

    def to_dict(self, *, show_values: bool = False) -> dict[str, Any]:
        """Materialize everything into a dict. Prefer `write_json` for large results.

        Cell values are masked unless `show_values=True`: added/removed rows keep only their
        key columns, and changed cells show `***` (NULL stays None) for old/new. The
        `"values"` field says which ("masked" / "shown"). The `added`/`removed`/
        `changed_cells` properties always give the raw values.
        """
        from lakesift.redact import values_label

        row = self._row_obj(show_values)
        cell = _cell_obj if show_values else _masked_cell_obj
        out = {
            "key": self.key,
            "values": values_label(show_values),
            "engine": self.engine,
            "not_verified": self.not_verified,
            "summary": self.summary(),
            "schema_changes": [_schema_change_obj(c) for c in self.schema_changes],
            "changed_by_column": [_col_count_obj(t) for t in self.changed_by_column],
            "explanations": self._explanations_obj(show_values),
            "left_out": self.left_out,
            "changed_after": list(self.changed_after),
            "added": [row(r) for r in self.added],
            "removed": [row(r) for r in self.removed],
            "changed_cells": [cell(c) for c in self.changed_cells],
        }
        # Last, after every row was read: did an input change meanwhile?
        out["inputs"] = self.check_inputs()
        return out

    def to_json(self, *, indent: int | None = 2, show_values: bool = False) -> str:
        return json_dumps(self.to_dict(show_values=show_values), indent=indent)

    def write_json(self, stream, *, show_values: bool = False) -> dict[str, Any] | None:
        """Stream the JSON output one row/cell at a time (no full materialization).

        Compact (no-whitespace) format — meant for pipes/redirection rather than
        for humans to read. Values are masked unless `show_values=True` (see `to_dict`).
        """
        from lakesift.redact import values_label

        row = self._row_obj(show_values)
        cell = _cell_obj if show_values else _masked_cell_obj

        def dump(obj: Any) -> str:
            return json_dumps(obj, separators=(",", ":"))

        def array(items: Iterable[Any], to_obj: Callable[[Any], Any]) -> None:
            stream.write("[")
            for i, it in enumerate(items):
                if i:
                    stream.write(",")
                stream.write(dump(to_obj(it)))
            stream.write("]")

        stream.write("{")
        stream.write('"key":' + dump(self.key))
        stream.write(',"values":' + dump(values_label(show_values)))
        stream.write(',"engine":' + dump(self.engine))
        stream.write(',"not_verified":' + dump(self.not_verified))
        stream.write(',"summary":' + dump(self.summary()))
        stream.write(',"schema_changes":')
        array(self.schema_changes, _schema_change_obj)
        stream.write(',"changed_by_column":')
        array(self.changed_by_column, _col_count_obj)
        stream.write(',"explanations":' + dump(self._explanations_obj(show_values)))
        stream.write(',"left_out":' + dump(self.left_out))
        stream.write(',"changed_after":')
        array(self.changed_after, lambda k: k)
        stream.write(',"added":')
        array(self.added, row)
        stream.write(',"removed":')
        array(self.removed, row)
        stream.write(',"changed_cells":')
        array(self.changed_cells, cell)
        # Written last, after every row was streamed: did an input change meanwhile? A reader
        # of the JSON alone must be able to tell (status "changed" also makes the CLI exit 2).
        inputs = self.check_inputs()
        stream.write(',"inputs":' + dump(inputs))
        stream.write("}")
        return inputs

    # --- resource lifetime ---
    def close(self) -> None:
        if self._resource is not None:
            from lakesift import _spill

            con, self._resource = self._resource, None
            _spill.close(con)

    def __enter__(self) -> "DiffResult":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:  # pragma: no cover - safety net
        try:
            self.close()
        except Exception:
            pass
