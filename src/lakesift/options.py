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
"""Options that change which rows and columns are compared, and the account of what they left out.

`--rename`, glob patterns in `--exclude`, `--latest-by`, `--deleted-flag`, `--changed-after` and
`--json-columns`. An option may make two tables compare equal that are not, so everything one
leaves out or counts as equal is counted, and every output carries the counts
(`DiffResult.left_out`). When rows were left out and none remains on either side, there was no
comparison: that is an error, not "equal".

The rows are prepared in this order, each side by itself:

1. `rename`: columns of the left side get the name they have on the right. All other options,
   the key included, use that name.
2. `latest_by`: of the rows of one key only the one with the highest value stays. Two rows that
   share the highest value, or a NULL among several rows, are an error: nothing says which one
   is the latest.
3. `deleted_flag`: rows whose flag is true go. This comes after `latest_by`, so a key whose last
   version is a deletion is gone, and does not fall back to the version before.
4. `changed_after`: keys the left side (the source) changed after a time are set aside on both
   sides, since the copy may not have them yet. They are reported apart, with what differs.

The result is a pair of DuckDB views, which either engine then compares. A database side that an
option touches has its rows read first (`--engine sql`); the caller says so in the report.
"""

from __future__ import annotations

import datetime as _dt
import json
import re
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from typing import Any, Callable, Iterator, Mapping, Sequence

from lakesift import rules
from lakesift._sql import quote_identifier as _q
from lakesift.core import (
    DiffError,
    _fetch_batched,
    _first_row,
    _has_duplicate_keys,
    _null_key_count,
    _out_cols,
    _same,
    _stream_dicts,
    _text_cols,
)

SIDES = ("left", "right")
_NAMES_SHOWN = 10


# --- what the user asked for ------------------------------------------------------------------


@dataclass(frozen=True)
class Options:
    rename: dict[str, str] = field(default_factory=dict)  # left name -> right name
    json_columns: tuple[str, ...] = ()
    deleted_flag: str | None = None
    latest_by: tuple[str, ...] = ()
    changed_column: str | None = None
    cutoff_ns: int = 0
    cutoff: str = ""

    @classmethod
    def parse(cls, *, rename=None, json_columns=None, deleted_flag=None, latest_by=None,
              changed_after=None) -> "Options":
        pairs = list(rename.items() if isinstance(rename, Mapping) else rename or [])
        for i, name in ((0, "renamed twice"), (1, "the new name of two columns")):
            seen = [p[i].casefold() for p in pairs]
            twice = sorted({p[i] for p in pairs if seen.count(p[i].casefold()) > 1})
            if twice:
                raise DiffError(f"--rename: {twice} {'are' if len(twice) > 1 else 'is'} {name}")
        for old, new in pairs:
            if not old or not new or old == new:
                raise DiffError(f"--rename needs two different names, got {old!r} = {new!r}")
        json_columns = _names("--json-columns", json_columns)
        latest_by = _names("--latest-by", latest_by)
        if deleted_flag is not None and deleted_flag in latest_by:
            raise DiffError(f"column {deleted_flag!r} is named by both --deleted-flag and --latest-by")
        col, ns, text = None, 0, ""
        if changed_after is not None:
            col, when = changed_after
            if not col:
                raise DiffError("--changed-after needs a column: COLUMN=TIME")
            ns, text = parse_cutoff(when)
        return cls(dict(pairs), json_columns, deleted_flag or None, latest_by, col, ns, text)

    def names_for_left(self, columns: Sequence[str]) -> list[str]:
        """The names `columns` have in the left source itself."""
        back = {new: old for old, new in self.rename.items()}
        return [back.get(c, c) for c in columns]

    def rename_schema(self, lschema: dict[str, str], rschema: dict[str, str]) -> dict[str, str]:
        """The left schema with its new names; DiffError when a name is missing or taken."""
        for old, new in self.rename.items():
            if old not in lschema:
                raise DiffError(f"--rename {old}={new}: the left side has no column {old!r}")
            if new not in rschema:
                raise DiffError(f"--rename {old}={new}: the right side has no column {new!r}")
        taken = {c.casefold(): c for c in lschema if c not in self.rename}
        for old, new in self.rename.items():
            if new.casefold() in taken:
                raise DiffError(f"--rename {old}={new}: the left side already has a column "
                                f"{taken[new.casefold()]!r}")
        return {self.rename.get(c, c): t for c, t in lschema.items()}


def _names(option: str, columns) -> tuple[str, ...]:
    out = tuple([columns] if isinstance(columns, str) else columns or ())
    twice = sorted({c for c in out if out.count(c) > 1})
    if twice:
        raise DiffError(f"{option} names {twice} more than once")
    return out


_TIME = re.compile(r"\d{4}-\d\d-\d\d([T ]\d\d:\d\d(:\d\d(\.\d{1,6})?)?(Z|[+-]\d\d:?\d\d)?)?", re.ASCII)


def parse_cutoff(when: Any) -> tuple[int, str]:
    """A time as (nanoseconds since 1970 in UTC, its text). Without an offset it is UTC, as a
    TIMESTAMP without a time zone is everywhere in lake-sift."""
    if isinstance(when, _dt.datetime):
        t = when
    else:
        text = str(when).strip()
        if not _TIME.fullmatch(text):
            raise DiffError(f"--changed-after: {text!r} is not a time such as 2026-01-31T09:00:00Z "
                            "(at most 6 decimals)")
        text = re.sub(r"\.(\d+)", lambda m: "." + m[1].ljust(6, "0"), text.replace("Z", "+00:00"))
        text = re.sub(r"([+-]\d\d)(\d\d)$", r"\1:\2", text) if "T" in text or " " in text else text
        try:
            t = _dt.datetime.fromisoformat(text)
        except ValueError:
            raise DiffError(f"--changed-after: {str(when)!r} is not a valid time") from None
    if t.tzinfo is None:
        t = t.replace(tzinfo=_dt.timezone.utc)
    us = (t - _dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)) // _dt.timedelta(microseconds=1)
    utc = _dt.datetime(1970, 1, 1) + _dt.timedelta(microseconds=us)
    return us * 1000, utc.isoformat() + "Z"


def expand_exclude(patterns: Sequence[str] | None, lschema: Mapping, rschema: Mapping,
                   key: Sequence[str]) -> tuple[set[str], list[str]]:
    """The columns `--exclude` names, and its plain names that neither side has.

    A name one side has is that column, whatever characters it holds; otherwise `*`, `?` and
    `[...]` are a pattern (case-sensitive), which never matches a key column. A pattern that
    matches nothing is an error; a plain name that is nowhere has always been allowed (one list
    for many tables), and is reported."""
    names = [*lschema, *(c for c in rschema if c not in lschema)]
    out: set[str] = set()
    unknown = []
    for p in patterns or ():
        if p in names:
            out.add(p)
        elif any(c in p for c in "*?["):
            found = [c for c in names if c not in key and fnmatchcase(c, p)]
            if not found:
                raise DiffError(f"--exclude {p!r} matches no column besides the key")
            out.update(found)
        else:
            unknown.append(p)
    return out, unknown


# --- JSON -------------------------------------------------------------------------------------

_TOKEN = re.compile(
    r'[ \t\n\r]*(?:("[^"\\\x00-\x1f]*(?:\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4})[^"\\\x00-\x1f]*)*")'
    r"|(-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null)|([\[\]{},:]))")
_MAX_DEPTH = 200


class _NotJson(ValueError):
    pass


def canonical_json(text: str) -> str | None:
    """`text` without whitespace between tokens and with the keys of every object sorted; None
    when it is not JSON (or nested deeper than 200).

    Nothing else is evened out: numbers and string escapes stay as written, so `1.0` is not `1`.
    Keys sort by the string they stand for and equal keys keep their order, since readers differ
    on which of two equal keys counts."""
    pos = 0

    def token() -> tuple[str, int]:
        nonlocal pos
        m = _TOKEN.match(text, pos)
        if m is None:
            raise _NotJson
        pos = m.end()
        return m[m.lastindex], m.lastindex

    def value(tok: str, kind: int, depth: int) -> str:
        if kind != 3:
            return tok
        if depth == _MAX_DEPTH or tok not in "[{":
            raise _NotJson
        close = "]" if tok == "[" else "}"
        items: list[Any] = []
        t, k = token()
        if t == close and k == 3:
            return tok + close
        while True:
            if tok == "{":
                if k != 1 or token() != (":", 3):
                    raise _NotJson
                items.append((json.loads(t), t + ":" + value(*token(), depth + 1)))
            else:
                items.append(value(t, k, depth + 1))
            t, k = token()
            if k == 3 and t == close:
                break
            if (t, k) != (",", 3):
                raise _NotJson
            t, k = token()
        if tok == "{":
            items = [v for _, v in sorted(items, key=lambda i: i[0])]
        return tok + ",".join(items) + close

    try:
        out = value(*token(), 0)
    except _NotJson:
        return None
    return out if not text[pos:].strip(" \t\n\r") else None


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out = dict(pairs)
    if len(out) != len(pairs):
        raise _NotJson  # equal keys: their order counts
    return out


def _refuse(_: str) -> None:
    raise _NotJson  # NaN, Infinity


# Numbers stay as written, in a tuple so that 1 is not "1".
_FAST = json.JSONDecoder(object_pairs_hook=_unique, parse_int=lambda s: (s,),
                         parse_float=lambda s: (s,), parse_constant=_refuse)


def same_json(a: str, b: str) -> bool:
    """Whether both are JSON and have the same `canonical_json`. Without a backslash a string is
    its own spelling, so Python's parser, many times faster, can tell."""
    if "\\" not in a and "\\" not in b and a.count("[") + a.count("{") <= _MAX_DEPTH:
        try:
            return _FAST.decode(a) == _FAST.decode(b)
        except (ValueError, RecursionError):
            pass
    ca = canonical_json(a)
    return ca is not None and ca == canonical_json(b)


# --- the plan for one pair of tables ----------------------------------------------------------


class Plan:
    """`Options` for two known schemas (the left one already renamed). `items` collects what
    was left out; `rows_left_out` is how many rows that is."""

    def __init__(self, con: Any, opts: Options, key: Sequence[str], compare_cols: Sequence[str],
                 lschema: dict[str, str], rschema: dict[str, str], *,
                 allow_duplicates: bool = False) -> None:
        self.con, self.opts, self.key, self.compared = con, opts, list(key), list(compare_cols)
        self.types = {"left": lschema, "right": rschema}
        self.items: list[dict[str, Any]] = []
        self.rows_left_out = 0
        self.latest: dict[str, bool] = dict.fromkeys(SIDES, False)
        self.deleted: dict[str, bool] = dict.fromkeys(SIDES, False)
        self.one_sided: set[str] = set()  # columns only there for an option, not a schema change
        if opts.latest_by:
            self._plan_latest()
        if opts.deleted_flag:
            self._plan_deleted()
        if opts.changed_column:
            self._plan_changed(allow_duplicates)
        self._plan_json()
        if opts.rename:
            pairs = [{"left": a, "right": b} for a, b in opts.rename.items()]
            self._item("rename", "renamed", len(pairs), _named(
                len(pairs), "column", [f"{p['left']} -> {p['right']}" for p in pairs])
                + " compared under the right side's name", columns=pairs)

    # -- checks
    def _plan_latest(self) -> None:
        cols = self.opts.latest_by
        in_key = [c for c in cols if c in self.key]
        if in_key:
            raise DiffError(f"--latest-by names key columns: {in_key}")
        nowhere = [c for c in cols if not any(c in self.types[s] for s in SIDES)]
        if nowhere:
            raise DiffError(f"--latest-by names columns present on neither side: {nowhere}")
        for s in SIDES:
            have = [c for c in cols if c in self.types[s]]
            if have and len(have) < len(cols):
                raise DiffError(f"--latest-by: the {s} side has {have} but not "
                                f"{[c for c in cols if c not in have]}")
            for c in have:
                t = self.types[s][c]
                if not (rules.num_kind(t) in ("int64", "int128", "decimal") or t.upper() == "DATE"
                        or t.upper().startswith("TIMESTAMP")):
                    raise DiffError(f"--latest-by: column {c!r} on the {s} is {t}; only integers, "
                                    "decimals, dates and timestamps have an order that says which "
                                    "row is the latest")
            self.latest[s] = bool(have)
        if not any(self.latest.values()):
            raise DiffError(f"--latest-by: neither side has all of {list(cols)}")
        self._own("latest-by", cols)

    def _plan_deleted(self) -> None:
        c = self.opts.deleted_flag
        if c in self.key:
            raise DiffError(f"--deleted-flag names a key column: {c!r}")
        for s in SIDES:
            t = self.types[s].get(c)
            if t is not None and t != "BOOLEAN" and t != "VARCHAR" and rules.num_kind(t) not in (
                    "int64", "int128"):
                raise DiffError(f"--deleted-flag: column {c!r} on the {s} is {t}; it must be "
                                "BOOLEAN, an integer 0/1 or the text true/false")
            self.deleted[s] = t is not None
        if not any(self.deleted.values()):
            raise DiffError(f"--deleted-flag names a column present on neither side: {c!r}")
        self._own("deleted-flag", (c,))

    def _plan_changed(self, allow_duplicates: bool) -> None:
        c = self.opts.changed_column
        t = self.types["left"].get(c)
        if t is None:
            raise DiffError(f"--changed-after: the left side (the source) has no column {c!r}")
        if not t.upper().startswith("TIMESTAMP"):
            raise DiffError(f"--changed-after: column {c!r} is {t}; it must be a timestamp")
        if allow_duplicates:
            raise DiffError("--changed-after sets keys aside, so it needs unique keys; it cannot "
                            "be combined with --allow-duplicates")

    def _plan_json(self) -> None:
        for c in self.opts.json_columns:
            if c in self.key:
                raise DiffError(f"--json-columns names a key column: {c!r}")
            for s in SIDES:
                t = self.types[s].get(c)
                if t is None:
                    raise DiffError(f"--json-columns: the {s} side has no column {c!r}")
                if t.upper() not in ("VARCHAR", "JSON"):
                    raise DiffError(f"--json-columns: column {c!r} on the {s} is {t}, not text")
            if c not in self.compared:
                raise DiffError(f"--json-columns names {c!r}, which --exclude or --columns leaves out")

    def _own(self, option: str, columns: Sequence[str]) -> None:
        """Columns only one side has because the option needs them (a CDC copy's own columns)."""
        for s, other in (SIDES, SIDES[::-1]):
            only = [c for c in columns if c in self.types[s] and c not in self.types[other]]
            if only:
                self.one_sided.update(only)
                self._item(option, "schema_changes", len(only), _named(len(only), "column", only)
                           + f" only on the {s}, not counted as a schema change", side=s, columns=only)

    # -- the account
    def _item(self, option: str, what: str, count: int, text: str, **more: Any) -> None:
        self.items.append({"option": f"--{option}", "what": what, "count": int(count), **more,
                           "text": f"--{option}: {text}"})

    def _rows(self, option: str, what: str, side: str, count: int, text: str) -> None:
        self.rows_left_out += count
        self._item(option, what, count, f"{_n(count, 'row')} {text}", side=side)

    def note_columns(self, exclude: Sequence[str] | None, excluded: set[str], unknown: list[str],
                     columns: Sequence[str] | None) -> None:
        """What `--exclude` and `--columns` left out. Those columns are not read, so only the
        columns can be counted, not the differences in them."""
        names = [*self.types["left"], *(c for c in self.types["right"] if c not in self.types["left"])]
        none = "" if self.compared else "; nothing besides the key was compared"
        if exclude:
            cols = [c for c in names if c in excluded and c not in self.key]
            text = _named(len(cols), "column", cols) + " not compared" + none
            if unknown:
                text += f"; on neither side: {', '.join(unknown)}"
            self._item("exclude", "columns", len(cols), text, columns=cols, unknown=unknown)
        if columns:
            cols = [c for c in names if c not in columns and c not in self.key and c not in excluded]
            self._item("columns", "columns", len(cols),
                       _named(len(cols), "column", cols) + " not compared" + none, columns=cols)

    def note_equal(self, option: str, by_column: Sequence[tuple[str, int]]) -> None:
        """Cells that differ and that an option counts as equal."""
        n = sum(c for _, c in by_column)
        where = [f"{c} ({k:,})" for c, k in by_column if k]
        self._item(option, "cells", n, f"{_n(n, 'differing cell')} counted as equal"
                   + (f": {_listed(where)}" if where else ""),
                   by_column=[{"column": c, "count": k} for c, k in by_column if k])

    # -- reading
    def touches(self, side: str) -> bool:
        """Whether an option changes the rows or column names this side is read with."""
        return (self.latest[side] or self.deleted[side] or bool(self.opts.changed_column)
                or (side == "left" and bool(self.opts.rename)))

    def why_every_row(self, databases: Mapping[str, bool]) -> str | None:
        """Why a database side has to be read whole, or None."""
        used = [name for name, on in (
            ("--rename", databases["left"] and self.opts.rename),
            ("--latest-by", any(databases[s] and self.latest[s] for s in SIDES)),
            ("--deleted-flag", any(databases[s] and self.deleted[s] for s in SIDES)),
            ("--changed-after", any(databases.values()) and self.opts.changed_column)) if on]
        if not used:
            return None
        return (f"{', '.join(used)} cannot run inside the database yet; every row was read and "
                "compared by the SQL engine")

    def columns(self, side: str, proj: Sequence[str] | None) -> list[str] | None:
        """The source's own names of the columns to read (None: all of them)."""
        if proj is None:
            return None
        out = [*proj, *(c for c in self.helpers(side) if c not in proj)]
        return self.opts.names_for_left(out) if side == "left" else out

    def helpers(self, side: str) -> list[str]:
        out = list(self.opts.latest_by) if self.latest[side] else []
        if self.deleted[side]:
            out.append(self.opts.deleted_flag)
        if side == "left" and self.opts.changed_column and self.opts.changed_column not in out:
            out.append(self.opts.changed_column)
        return out

    # -- the rows
    def apply(self, lrel: Any, rrel: Any, proj: Sequence[str] | None) -> tuple[Any, Any]:
        """The relations to compare, in place of the ones read. A side given as None (a database
        no option touches) stays None."""
        rels = {"left": lrel, "right": rrel}
        views = {}
        source = ""
        for s in SIDES:
            if rels[s] is None or not self.touches(s):
                continue
            view = f"__lsr_{s}_read"
            rels[s].create_view(view, replace=True)
            if s == "left" and self.opts.rename:
                sel = ", ".join(f"{_q(c)} AS {_q(self.opts.rename.get(c, c))}" for c in rels[s].columns)
                view = self._view(s, "named", f"SELECT {sel} FROM {view}")
            if self.latest[s] or self.opts.changed_column:
                # Before any row goes: a NULL key is an error also in a row that would be dropped.
                n = _null_key_count(self.con, view, self.key)
                if n:
                    raise DiffError(f"{s} has {n} row(s) with NULL in key columns {self.key}; "
                                    "a NULL key cannot identify a row. Filter or fill them first.")
            if self.latest[s]:
                view = self._latest(s, view)
            if s == "left":
                source = view
            if self.deleted[s]:
                view = self._not_deleted(s, view)
            views[s] = view
        if self.opts.changed_column:
            views = self._set_aside(source, views)
        for s, view in views.items():
            cols = "*" if proj is None else ", ".join(_q(c) for c in proj)
            rels[s] = self.con.view(self._view(s, "kept", f"SELECT {cols} FROM {view}"))
        return rels["left"], rels["right"]

    def _view(self, side: str, name: str, sql: str) -> str:
        view = f"__lsr_{side}_{name}"
        self.con.execute(f"CREATE OR REPLACE VIEW {view} AS {sql}")
        return view

    def _count(self, sql: str) -> int:
        return int(_first_row(self.con, sql)[0])

    def _latest(self, side: str, view: str) -> str:
        """Only keys with more than one row go into a table, with their highest value."""
        cols = self.opts.latest_by
        order = f"struct_pack({', '.join(f'o{i} := x.{_q(c)}' for i, c in enumerate(cols))})"
        keys = ", ".join(f"x.{_q(k)}" for k in self.key)
        null = " OR ".join(f"x.{_q(c)} IS NULL" for c in cols)
        top = f"__lsr_{side}_top"
        self.con.execute(
            f"CREATE OR REPLACE TABLE {top} AS SELECT "
            + ", ".join(f"x.{_q(k)} AS k{i}" for i, k in enumerate(self.key))
            + f", max({order}) AS top, count(*) AS n, count(*) FILTER (WHERE {null}) AS unknown "
            f"FROM {view} x GROUP BY {keys} HAVING count(*) > 1")
        named = "+".join(cols)
        n = self._count(f"SELECT count(*) FROM {top} WHERE unknown > 0")
        if n:
            raise DiffError(f"--latest-by {named}: {_n(n, 'key')} on the {side} with several rows "
                            f"{_has(n)} a NULL in it, so nothing says which row is the latest")
        on = " AND ".join(f"x.{_q(k)} = t.k{i}" for i, k in enumerate(self.key))
        n = self._count(f"SELECT count(*) FROM (SELECT 1 FROM {view} x JOIN {top} t ON {on} "
                        f"WHERE {order} = t.top GROUP BY {keys} HAVING count(*) > 1)")
        if n:
            raise DiffError(f"--latest-by {named}: {_n(n, 'key')} on the {side} {_has(n)} more than "
                            "one row with the same highest value, so nothing says which row is the "
                            "latest. Add a column that orders them (such as a log sequence number)")
        gone = self._count(f"SELECT coalesce(sum(n - 1), 0) FROM {top}")
        self._rows("latest-by", "superseded_rows", side, gone, f"on the {side} replaced by a later one")
        return self._view(side, "latest", f"SELECT x.* FROM {view} x LEFT JOIN {top} t ON {on} "
                                          f"WHERE t.k0 IS NULL OR {order} = t.top")

    def _not_deleted(self, side: str, view: str) -> str:
        c = self.opts.deleted_flag
        x, t = _q(c), self.types[side][c]
        if t == "BOOLEAN":
            gone, known = x, "TRUE"
        elif t == "VARCHAR":
            gone, known = f"lower({x}) = 'true'", f"lower({x}) IN ('true', 'false')"
        else:
            gone, known = f"{x} = 1", f"{x} IN (0, 1)"
        n, odd = _first_row(self.con, f"SELECT count(*) FILTER (WHERE {gone}), "
                                      f"count(*) FILTER (WHERE NOT ({known})) FROM {view}")
        if odd:
            raise DiffError(f"--deleted-flag: {_n(int(odd), 'row')} on the {side} {_has(int(odd))} a value in "
                            f"{c!r} that is neither {'true nor false' if t == 'VARCHAR' else '0 nor 1'}")
        self._rows("deleted-flag", "deleted_rows", side, int(n), f"on the {side} marked as deleted")
        return self._view(side, "alive", f"SELECT * FROM {view} WHERE ({gone}) IS NOT TRUE")

    def _set_aside(self, source: str, views: dict[str, str]) -> dict[str, str]:
        from lakesift.explain import _ns

        lt, rt = self.types["left"], self.types["right"]
        for s in SIDES:  # the set-aside rows are not seen by the later check
            if _has_duplicate_keys(self.con, views[s], self.key):
                raise DiffError(f"{s} has duplicate keys; --changed-after needs unique keys.")
        c = self.opts.changed_column
        keys = ", ".join(_q(k) for k in self.key)
        self.con.execute(f"CREATE OR REPLACE TABLE __lsr_late AS SELECT DISTINCT {keys} FROM {source} x "
                         f"WHERE {_ns('x.' + _q(c), lt[c])} > {self.opts.cutoff_ns}")
        keys_late = self._count("SELECT count(*) FROM __lsr_late")
        on = {"left": " AND ".join(f"t.{_q(k)} IS NOT DISTINCT FROM x.{_q(k)}" for k in self.key),
              "right": " AND ".join(_same(f"t.{_q(k)}", f"x.{_q(k)}", lt[k], rt[k]) for k in self.key)}
        self._item("changed-after", "keys", keys_late,
                   f"{_n(keys_late, 'key')} changed on the left after {self.opts.cutoff}, set aside",
                   after=self.opts.cutoff)
        out = {}
        for s in SIDES:
            self._view(s, "late", f"SELECT x.* FROM {views[s]} x SEMI JOIN __lsr_late t ON {on[s]}")
            out[s] = self._view(s, "early", f"SELECT x.* FROM {views[s]} x ANTI JOIN __lsr_late t ON {on[s]}")
            self._rows("changed-after", "set_aside_rows", s,
                       self._count(f"SELECT count(*) FROM __lsr_{s}_late"), f"on the {s} set aside")
        return out

    def refuse_empty(self, rows: Callable[[], tuple[int, int]]) -> None:
        """DiffError when options left rows out and no row of either side remains."""
        if self.rows_left_out and not any(rows()):
            raise DiffError("the options left out every row, so nothing was compared ("
                            + "; ".join(i["text"] for i in self.items if "side" in i and i["what"].endswith("_rows"))
                            + ")")

    # -- JSON columns
    def even_json(self, right: str, left: str, key_join: str) -> list[tuple[str, int]]:
        """Give the view `right` the text of `left` in the JSON cells that are the same apart from
        key order and whitespace, so every later query sees them as equal. Returns how many
        cells that is, per column. Keys are unique in both views.

        Only cells whose text differs come to Python, by row number: the key stays in DuckDB."""
        if not self.opts.json_columns:
            return []
        counts, joins, replace = [], "", []
        for i, c in enumerate(self.opts.json_columns):
            pairs, same = f"__lsr_json_{right}_{i}_pairs", f"__lsr_json_{right}_{i}"
            a, b = f"CAST(l.{_q(c)} AS VARCHAR)", f"CAST(r.{_q(c)} AS VARCHAR)"
            keys = ", ".join(f"r.{_q(k)} AS k{j}" for j, k in enumerate(self.key))
            self.con.execute(f"CREATE OR REPLACE TABLE {pairs} AS SELECT {keys}, {a} AS a, {b} AS b "
                             f"FROM {left} l JOIN {right} r ON {key_join} WHERE {a} <> {b}")
            self.con.execute("CREATE OR REPLACE TABLE __lsr_json_ids (n BIGINT)")
            for ids in _batches(self._same_ids(pairs)):
                self._insert_ids(ids)
            self.con.execute(f"CREATE OR REPLACE TABLE {same} AS SELECT * EXCLUDE (b) FROM {pairs} "
                             "WHERE rowid IN (SELECT n FROM __lsr_json_ids)")
            for t in (pairs, "__lsr_json_ids"):
                self.con.execute(f"DROP TABLE {t}")
            counts.append((c, self._count(f"SELECT count(*) FROM {same}")))
            on = " AND ".join(f"x.{_q(k)} IS NOT DISTINCT FROM j{i}.k{j}" for j, k in enumerate(self.key))
            joins += f" LEFT JOIN {same} j{i} ON {on}"
            replace.append(f"CASE WHEN j{i}.a IS NOT NULL THEN CAST(j{i}.a AS {self.types['right'][c]}) "
                           f"ELSE x.{_q(c)} END AS {_q(c)}")
        self.con.execute(f"ALTER VIEW {right} RENAME TO {right}_as_read")
        self.con.execute(f"CREATE VIEW {right} AS SELECT x.* REPLACE ({', '.join(replace)}) "
                         f"FROM {right}_as_read x{joins}")
        return counts

    def _same_ids(self, pairs: str) -> Iterator[int]:
        cur = self.con.cursor()
        cur.execute(f"SELECT rowid, a, b FROM {pairs}")
        for n, a, b in _fetch_batched(cur):
            if same_json(a, b):
                yield n

    def _insert_ids(self, ids: list[int]) -> None:
        import pyarrow as pa

        self.con.register("__lsr_ids", pa.table({"n": pa.array(ids, pa.int64())}))
        try:
            self.con.execute("INSERT INTO __lsr_json_ids SELECT n FROM __lsr_ids")
        finally:
            self.con.unregister("__lsr_ids")

    # -- the keys set aside
    def late_keys(self, preds: Mapping[str, str], key_join: str):
        """A factory streaming the keys `--changed-after` set aside whose rows differ, as
        ``{"key": {...}, "status": "changed" | "only_left" | "only_right"}``."""
        if not self.opts.changed_column:
            return ()
        self.even_json("__lsr_right_late", "__lsr_left_late", key_join)
        lt, k0 = self.types["left"], _q(self.key[0])
        differ = " OR ".join(f"({p})" for p in preds.values()) or "FALSE"
        lon = " AND ".join(f"t.{_q(k)} IS NOT DISTINCT FROM l.{_q(k)}" for k in self.key)
        ron = " AND ".join(_same(f"t.{_q(k)}", f"r.{_q(k)}", lt[k], self.types["right"][k])
                           for k in self.key)
        status = (f"CASE WHEN l.{k0} IS NULL AND r.{k0} IS NULL THEN 'same' "
                  f"WHEN r.{k0} IS NULL THEN 'only_left' WHEN l.{k0} IS NULL THEN 'only_right' "
                  f"WHEN {differ} THEN 'changed' ELSE 'same' END")
        self.con.execute(
            f"CREATE OR REPLACE TABLE __lsr_late_status AS SELECT "
            + ", ".join(f"t.{_q(k)} AS k{i}" for i, k in enumerate(self.key))
            + f", {status} AS status FROM __lsr_late t LEFT JOIN __lsr_left_late l ON {lon} "
            f"LEFT JOIN __lsr_right_late r ON {ron}")
        n = dict(self.con.execute("SELECT status, count(*) FROM __lsr_late_status GROUP BY 1").fetchall())
        counts = {s: int(n.get(s, 0)) for s in ("changed", "only_left", "only_right")}
        total = sum(counts.values())
        self._item("changed-after", "differing_keys", total,
                   f"{_n(total, 'key')} set aside {'differs' if total == 1 else 'differ'} "
                   f"({counts['changed']:,} changed, {counts['only_left']:,} only on the left, "
                   f"{counts['only_right']:,} only on the right)", by_status=counts)
        types = {f"k{i}": lt[k] for i, k in enumerate(self.key)}
        rows = _stream_dicts(
            self.con, f"SELECT {_out_cols('', list(types), types)}, status FROM __lsr_late_status "
            f"WHERE status <> 'same' ORDER BY {', '.join('__lsr_late_status.' + c for c in types)}",
            _text_cols(list(types), types))

        def factory() -> Iterator[dict[str, Any]]:
            for row in rows():
                yield {"key": {k: row[f"k{i}"] for i, k in enumerate(self.key)}, "status": row["status"]}

        return factory


def _batches(items: Iterator[int], size: int = 20_000) -> Iterator[list[int]]:
    out: list[int] = []
    for i in items:
        out.append(i)
        if len(out) == size:
            yield out
            out = []
    if out:
        yield out


def _n(n: int, what: str) -> str:
    return f"{n:,} {what}{'' if n == 1 else 's'}"


def _has(n: int) -> str:
    return "has" if n == 1 else "have"


def _listed(names: Sequence[str]) -> str:
    more = len(names) - _NAMES_SHOWN
    return ", ".join(names[:_NAMES_SHOWN]) + (f", +{more:,} more" if more > 0 else "")


def _named(n: int, what: str, names: Sequence[str]) -> str:
    return _n(n, what) + (f" ({_listed(names)})" if names else "")
