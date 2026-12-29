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

"""Why the differences may be there: patterns the changed cells and unmatched keys fit.

A finished comparison is read again and each changed column is tested for a few common causes:
timestamps apart by one constant offset, text cut to a length, values that differ only in
trailing whitespace or case, numbers that lost decimal places, NULL against an empty string.
Unmatched text keys are tested for trailing whitespace and case too.

An explanation changes nothing: the cells and rows it covers still count as differences and the
exit code stays. Each one is only a possibility and says how many of how many cells (or keys)
fit it, so a pattern that covers 3 of 1,000 cells reads as what it is. One cell can fit more
than one explanation.

The report must not leak values. An explanation holds counts, a time offset, a length or a
number of decimal places, never a value; the offset and the length are only given when at least
two cells share them. Where an offset begins or ends is a value of the column, so it is hidden
like any other value unless values are shown.

Both engines and every source give the same explanations, because every changed cell and
unmatched row is in the views ``l`` and ``r`` they are read from. Two facts need unchanged rows
as well: from when on an offset holds, and keys that collide with a matched key. They are read
from the whole side (:class:`Sides`), which the bucket engine does not have for a database;
``notes`` then says so.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Sequence

from lakesift import rules
from lakesift._sql import quote_identifier as _q

TIME_SHIFT = "time_shift"
TRUNCATED_TEXT = "truncated_text"
TRAILING_SPACE = "trailing_space"
CASE = "case"
CASE_AND_TRAILING_SPACE = "case_and_trailing_space"
FEWER_DECIMALS = "fewer_decimals"
NULL_VS_EMPTY = "null_vs_empty"
KEY_COLLISION = "key_collision"

_TIMESTAMPS = frozenset(t for t in rules.TEMPORAL_SCALAR if t.startswith("TIMESTAMP"))
_NS = 10**9
_DAY = 86_400 * _NS
_QUARTER = 900 * _NS
_ZONE_MAX = 14 * 3600 * _NS  # the largest UTC offset in use
_MAX_SHIFTS = 3  # per column: a zone with daylight saving time gives two
_CELLS = "__lsr_cells"
_SPACE = "' ' || chr(9) || chr(10) || chr(13)"


@dataclass(frozen=True)
class Explanation:
    """One pattern. ``fits`` of ``of`` changed cells of ``column`` fit it, or, for a pattern in
    the key (``column`` None), of the rows that are only on ``side``."""

    kind: str
    fits: int
    of: int
    column: str | None = None
    side: str | None = None  # the side that is cut, padded, NULL, or holds the keys
    detail: dict[str, Any] = field(default_factory=dict)
    values: dict[str, Any] = field(default_factory=dict)  # column values: hidden by default

    def to_obj(self, show_values: bool = False) -> dict[str, Any]:
        from lakesift.redact import mask_value

        out = {"kind": self.kind, "column": self.column, "side": self.side, "fits": self.fits,
               "of": self.of, **self.detail}
        out.update({k: v if show_values else mask_value(v) for k, v in self.values.items()})
        out["text"] = describe(self, show_values)
        return out


@dataclass(frozen=True)
class Explanations:
    """``status`` is "done", "off" (not asked for) or "failed" (``why``); a failure never
    changes the comparison's result."""

    status: str = "done"
    items: tuple[Explanation, ...] = ()
    notes: tuple[str, ...] = ()
    why: str | None = None

    @property
    def note(self) -> str | None:
        """What was not looked for, as one line."""
        return "; ".join(self.notes) or None

    def to_obj(self, show_values: bool = False) -> dict[str, Any]:
        out: dict[str, Any] = {"status": self.status,
                               "items": [i.to_obj(show_values) for i in self.items],
                               "notes": list(self.notes)}
        return {**out, "why": self.why} if self.why else out


@dataclass(frozen=True)
class Sides:
    """The view holding every row of each side (None: only the rows of differing buckets were
    read), and the side to look for the start of an offset in. That is the left one, or the
    right one when only the left is a database, so that both engines read the same rows."""

    left: str | None
    right: str | None
    range_side: str = "left"


# --- wording ----------------------------------------------------------------------------------


def fmt_shift(ns: int) -> str:
    """An offset as `+9h`, `-1h30m`, `+1d`, `+0.5s`."""
    sign, n = ("-", -ns) if ns < 0 else ("+", ns)
    out = ""
    for unit, size in (("d", _DAY), ("h", 3600 * _NS), ("m", 60 * _NS)):
        if n >= size:
            out += f"{n // size}{unit}"
            n %= size
    if n or not out:
        frac = f"{n % _NS:09d}".rstrip("0")
        out += f"{n // _NS}{'.' + frac if frac else ''}s"
    return sign + out


def _count(e: Explanation, what: str) -> str:
    return f"{e.fits:,} of {e.of:,} {what}{'' if e.of == 1 else 's'}"


def describe(e: Explanation, show_values: bool = False) -> str:
    """One line for people, without the column name."""
    d = e.detail
    if e.column is None:
        name = "removed key" if e.side == "left" else "added key"
        n = _count(e, name)
        if e.kind == KEY_COLLISION:
            return (f"warning: {n} differ only in case or trailing whitespace from another key "
                    f"on the {e.side}; a system that ignores those keeps one row of them")
        what = {TRAILING_SPACE: "trailing whitespace", CASE: "case",
                CASE_AND_TRAILING_SPACE: "case and trailing whitespace"}[e.kind]
        other = "an added" if e.side == "left" else "a removed"
        return f"{n} may be {other} key that differs only in {what}"
    n = _count(e, "changed cell")
    if e.kind == TIME_SHIFT:
        guess = "possible time zone shift" if d["zone_like"] else "possible constant offset"
        text = f"{guess} of {d['shift']} (right minus left): {n}"
        start, end = e.values.get("start"), e.values.get("end")
        if start is None and end is None:
            return text
        parts = []
        for v, word, rows, where in ((start, "starting at", d["rows_before"], "earlier"),
                                     (end, "ending at", d["rows_after"], "later")):
            if v is not None:
                at = str(v) if show_values else "a certain value"
                parts.append(f"{word} {at} ({rows:,} {where} row{'' if rows == 1 else 's'} "
                             f"on the {d['range_side']} without it)")
        return text + ", " + " and ".join(parts)
    if e.kind == TRUNCATED_TEXT:
        unit = d["unit"][:-1] if d["length"] == 1 else d["unit"]
        return f"possible truncation to {d['length']:,} {unit} on the {e.side}: {n}"
    if e.kind == TRAILING_SPACE:
        on = "" if e.side is None else f" (extra on the {e.side})"
        return f"only trailing whitespace differs{on}: {n}"
    if e.kind == CASE:
        return f"only upper/lower case differs: {n}"
    if e.kind == CASE_AND_TRAILING_SPACE:
        return f"only case and trailing whitespace differ: {n}"
    if e.kind == FEWER_DECIMALS:
        s = d["decimals"]
        return (f"possible loss of decimals on the {e.side}, which keeps at most {s} "
                f"decimal place{'' if s == 1 else 's'}: {n} "
                f"({d['cut']:,} fit cutting off, {d['rounded']:,} fit rounding)")
    if e.kind == NULL_VS_EMPTY:
        return f"NULL on the {e.side}, an empty string on the other side: {n}"
    raise ValueError(e.kind)  # pragma: no cover


# --- queries ----------------------------------------------------------------------------------


def _is_text(lt: str, rt: str) -> bool:
    return lt == rt == "VARCHAR"


def _is_time(lt: str, rt: str) -> bool:
    ok = _TIMESTAMPS | {"DATE"}
    return lt in ok and rt in ok


def _is_number(lt: str, rt: str) -> bool:
    return rules.num_kind(lt) is not None and rules.num_kind(rt) is not None


def _rtrim(x: str) -> str:
    return f"rtrim({x}, {_SPACE})"


def _ns(x: str, t: str) -> str:
    """A date or timestamp as nanoseconds since 1970 (HUGEINT); NULL when infinite."""
    if t == "DATE":
        return f"(CASE WHEN isfinite({x}) THEN CAST({x} - DATE '1970-01-01' AS HUGEINT) * {_DAY} END)"
    if t == "TIMESTAMP_NS":
        # isfinite() has no TIMESTAMP_NS form: infinity is the end of its int64 range
        n = f"epoch_ns({x})"
        return f"(CASE WHEN abs(CAST({n} AS HUGEINT)) < {2**63 - 1} THEN CAST({n} AS HUGEINT) END)"
    ts = x if t in ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE") else f"TRY_CAST({x} AS TIMESTAMP)"
    return f"(CASE WHEN isfinite({ts}) THEN CAST(epoch_us({ts}) AS HUGEINT) * 1000 END)"


class _Run:
    def __init__(self, con: Any) -> None:
        self.con = con

    def rows(self, sql: str) -> list[tuple]:
        return self.con.execute(sql).fetchall()

    def row(self, sql: str) -> tuple:
        return self.rows(sql)[0]


def _enough(fits: int, of: int, least: int = 2) -> bool:
    """A pattern that few cells fit is as likely chance: at least ``least`` and a tenth."""
    return fits >= least and fits * 10 >= of


def _text(run: _Run, i: int, col: str, n: int) -> list[Explanation]:
    a, b = f"a{i}", f"b{i}"
    space = f"({a} <> {b} AND {_rtrim(a)} = {_rtrim(b)})"
    case = f"({a} <> {b} AND lower({a}) = lower({b}))"
    both = (f"(lower({_rtrim(a)}) = lower({_rtrim(b)}) AND {_rtrim(a)} <> {_rtrim(b)} "
            f"AND lower({a}) <> lower({b}))")
    left_longer = f"length({a}) > length({b})"
    s, s_left, s_right, c, cs, lnull, rnull = run.row(
        f"SELECT count(*) FILTER (WHERE {space}), "
        f"count(*) FILTER (WHERE {space} AND {left_longer}), "
        f"count(*) FILTER (WHERE {space} AND length({a}) < length({b})), "
        f"count(*) FILTER (WHERE {case}), count(*) FILTER (WHERE {both}), "
        f"count(*) FILTER (WHERE {a} IS NULL AND {b} = ''), "
        f"count(*) FILTER (WHERE {b} IS NULL AND {a} = '') FROM {_CELLS} WHERE d{i}")
    out = []
    if s:
        side = "left" if s_left == s else "right" if s_right == s else None
        out.append(Explanation(TRAILING_SPACE, s, n, col, side))
    if c:
        out.append(Explanation(CASE, c, n, col))
    if cs:
        out.append(Explanation(CASE_AND_TRAILING_SPACE, cs, n, col))
    for k, side in ((lnull, "left"), (rnull, "right")):
        if k:
            out.append(Explanation(NULL_VS_EMPTY, k, n, col, side))
    for long, short, side in ((a, b, "right"), (b, a, "left")):
        where = (f"d{i} AND {short} <> '' AND length({short}) < length({long}) "
                 f"AND starts_with({long}, {short}) AND {_rtrim(long)} <> {_rtrim(short)}")
        best = None
        for fn, unit in (("length", "characters"), ("strlen", "bytes")):
            got = run.rows(f"SELECT {fn}({short}) AS n, count(*) AS c FROM {_CELLS} WHERE {where} "
                           "GROUP BY 1 ORDER BY c DESC, n DESC LIMIT 1")
            if got and (best is None or got[0][1] > best[1]):
                best = (int(got[0][0]), int(got[0][1]), unit)
        if best and _enough(best[1], n):
            out.append(Explanation(TRUNCATED_TEXT, best[1], n, col, side,
                                   {"length": best[0], "unit": best[2]}))
    return out


def _numbers(run: _Run, i: int, col: str, n: int, lt: str, rt: str) -> list[Explanation]:
    """Values as whole numbers of 10^-18, from their printed digits (a float's shortest form).
    Left out: 10^18 and above, and values with more than 18 decimal places."""

    def dec(x: str, t: str) -> str:
        d = f"TRY_CAST(CAST({x} AS VARCHAR) AS DECIMAL(36,18))"
        return f"(CASE WHEN TRY_CAST(CAST({d} AS VARCHAR) AS {t}) = {x} THEN CAST({d} AS VARCHAR) END)"

    def places(s: str) -> str:
        return f"(18 - (length({s}) - length(rtrim({s}, '0'))))"

    def whole(s: str) -> str:
        return f"CAST(replace({s}, '.', '') AS HUGEINT)"

    base = (f"SELECT ta, tb, {places('ta')} AS pa, {places('tb')} AS pb, {whole('ta')} AS wa, "
            f"{whole('tb')} AS wb FROM (SELECT {dec(f'a{i}', lt)} AS ta, {dec(f'b{i}', rt)} AS tb "
            f"FROM {_CELLS} WHERE d{i}) WHERE ta IS NOT NULL AND tb IS NOT NULL")
    out = []
    for p, q, w, v, side in (("pa", "pb", "wa", "wb", "right"), ("pb", "pa", "wb", "wa", "left")):
        gap = f"abs({w} - {v})"
        cut = f"(abs({v}) <= abs({w}) AND {gap} < unit)"
        near = f"(2 * {gap} <= unit)"
        c, r, k, s = run.row(
            f"SELECT count(*) FILTER (WHERE {cut}), count(*) FILTER (WHERE {near}), "
            f"count(*) FILTER (WHERE {cut} OR {near}), max({q}) FILTER (WHERE {cut} OR {near}) "
            f"FROM (SELECT *, CAST('1' || repeat('0', CAST(18 - {q} AS INTEGER)) AS HUGEINT) AS unit "
            f"FROM ({base}) WHERE {q} < {p})")
        if k and _enough(k, n, 1):
            out.append(Explanation(FEWER_DECIMALS, k, n, col, side,
                                   {"decimals": int(s), "cut": c, "rounded": r}))
    return out


def _shifts(run: _Run, i: int, col: str, n: int, lt: str, rt: str, sides: Sides,
            notes: list[str]) -> list[Explanation]:
    x, t = ("na", lt) if sides.range_side == "left" else ("nb", rt)
    v = "a" if x == "na" else "b"
    got = run.rows(
        f"SELECT nb - na AS d, count(*) AS c, min({x}), max({x}), "
        f"CAST(arg_min({v}, {x}) AS VARCHAR), CAST(arg_max({v}, {x}) AS VARCHAR) FROM "
        f"(SELECT a{i} AS a, b{i} AS b, {_ns(f'a{i}', lt)} AS na, {_ns(f'b{i}', rt)} AS nb "
        f"FROM {_CELLS} WHERE d{i}) WHERE na <> nb "
        f"GROUP BY 1 ORDER BY c DESC, abs(d), d LIMIT 10")
    out: list[Explanation] = []
    view = sides.left if sides.range_side == "left" else sides.right
    for d, c, lo, hi, lo_text, hi_text in got:
        zone = (d % _QUARTER == 0 and abs(d) <= _ZONE_MAX) or (lt == rt == "DATE" and abs(d) == _DAY)
        if not (_enough(c, n) if zone else c >= 3 and 2 * c >= n):
            continue
        detail: dict[str, Any] = {"shift": fmt_shift(d), "zone_like": zone,
                                  "range_side": sides.range_side, "rows_before": None,
                                  "rows_after": None, "rows_within": None}
        values: dict[str, Any] = {"start": None, "end": None}
        if view is None:
            note = (f"where an offset starts or ends in {col!r} was not looked for: the unchanged "
                    "rows stayed in the database (--engine sql reads them)")
            if note not in notes:
                notes.append(note)
        else:
            ns = _ns(f"x.{_q(col)}", t)
            before, within, after = run.row(
                f"SELECT count(*) FILTER (WHERE n < {lo}), count(*) FILTER (WHERE n BETWEEN {lo} "
                f"AND {hi}), count(*) FILTER (WHERE n > {hi}) FROM (SELECT {ns} AS n FROM {view} x)")
            detail.update(rows_before=before, rows_after=after, rows_within=within)
            # A stretch of its own only when nearly all of its rows have the offset.
            if (within - c) * 10 <= within:
                values = {"start": lo_text if before else None, "end": hi_text if after else None}
        out.append(Explanation(TIME_SHIFT, c, n, col, None, detail, values))
        if len(out) == _MAX_SHIFTS:
            break
    return out


def _keys(run: _Run, key: Sequence[str], text_keys: list[str], ltypes: dict[str, str],
          rtypes: dict[str, str], key_join: str, same: Callable[[str, str, str, str], str],
          unmatched: dict[str, int], sides: Sides, notes: list[str]) -> list[Explanation]:
    tables = {"left": ("__lsr_lk", "l", "r"), "right": ("__lsr_rk", "r", "l")}
    cols = ", ".join(f"x.{_q(k)}" for k in key)
    others = [k for k in key if k not in text_keys]

    def fold_space(x: str) -> str:
        return _rtrim(x)

    def fold_case(x: str) -> str:
        return f"lower({x})"

    def fold_both(x: str) -> str:
        return f"lower({_rtrim(x)})"

    out: list[Explanation] = []
    try:
        for t, me, other in tables.values():
            sel = ", ".join(f"{me}.{_q(k)}" for k in key)
            run.con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT {sel} FROM {me} "
                            f"ANTI JOIN {other} ON {key_join}")
        if all(unmatched.values()):
            for side, mine, its in (("left", "__lsr_lk", "__lsr_rk"), ("right", "__lsr_rk", "__lsr_lk")):
                mt, it = (ltypes, rtypes) if side == "left" else (rtypes, ltypes)

                def exists(fold: Callable[[str], str]) -> str:
                    on = [f"{fold(f'm.{_q(k)}')} = {fold(f'o.{_q(k)}')}" for k in text_keys]
                    on += [same(f"m.{_q(k)}", f"o.{_q(k)}", mt[k], it[k]) for k in others]
                    return f"SELECT m.rowid FROM {mine} m SEMI JOIN {its} o ON {' AND '.join(on)}"

                s, c, b = run.row(
                    f"SELECT count(*) FILTER (WHERE s), count(*) FILTER (WHERE c AND NOT s), "
                    f"count(*) FILTER (WHERE b AND NOT s AND NOT c) FROM ("
                    f"SELECT rowid IN ({exists(fold_space)}) AS s, rowid IN ({exists(fold_case)}) AS c, "
                    f"rowid IN ({exists(fold_both)}) AS b FROM {mine})")
                for kind, k in ((TRAILING_SPACE, s), (CASE, c), (CASE_AND_TRAILING_SPACE, b)):
                    if k:
                        out.append(Explanation(kind, k, unmatched[side], None, side,
                                               {"key": list(text_keys)}))
        for side, mine, view, read in (("left", "__lsr_lk", sides.left, "l_all"),
                                       ("right", "__lsr_rk", sides.right, "r_all")):
            if not unmatched[side]:
                continue
            if view is None:
                notes.append(f"keys on the {side} that differ only in case or trailing whitespace "
                             "were looked for only among the rows read from the database "
                             "(--engine sql reads them all)")
            on = " AND ".join([f"{fold_both(f'x.{_q(k)}')} = {fold_both(f'm.{_q(k)}')}" for k in text_keys]
                              + [f"x.{_q(k)} IS NOT DISTINCT FROM m.{_q(k)}" for k in others])
            folded = [f"{fold_both(_q(k))} AS f{j}" for j, k in enumerate(text_keys)]
            folded += [f"{_q(k)} AS o{j}" for j, k in enumerate(others)]
            names = [f"f{j}" for j in range(len(text_keys))] + [f"o{j}" for j in range(len(others))]
            back = [f"g.f{j} = {fold_both(f'm.{_q(k)}')}" for j, k in enumerate(text_keys)]
            back += [f"g.o{j} IS NOT DISTINCT FROM m.{_q(k)}" for j, k in enumerate(others)]
            k, = run.row(
                f"SELECT count(*) FROM {mine} m SEMI JOIN (SELECT {', '.join(names)} FROM "
                f"(SELECT {', '.join(folded)} FROM (SELECT DISTINCT {cols} FROM {view or read} x "
                f"SEMI JOIN {mine} m ON {on})) GROUP BY {', '.join(names)} HAVING count(*) > 1) g "
                f"ON {' AND '.join(back)}")
            if k:
                out.append(Explanation(KEY_COLLISION, k, unmatched[side], None, side,
                                       {"key": list(text_keys), "every_row_checked": view is not None}))
    finally:
        for t, _, _ in tables.values():
            run.con.execute(f"DROP TABLE IF EXISTS {t}")
    return out


def explain(con: Any, *, key: Sequence[str], key_join: str, preds: dict[str, str],
            ltypes: dict[str, str], rtypes: dict[str, str],
            changed_by_column: Sequence[tuple[str, int]], unmatched: dict[str, int],
            sides: Sides, same: Callable[[str, str, str, str], str]) -> Explanations:
    """The explanations for a comparison whose views ``l``/``r`` are in ``con`` (a cursor).

    ``preds`` are the comparison's own "different" predicates, so options such as a tolerance
    count here as they did there. ``unmatched`` holds the number of removed (left) and added
    (right) rows. The changed cells go into one table first, by one join, and are read from
    there; DuckDB spills it like any other."""
    run = _Run(con)
    notes: list[str] = []
    items: list[Explanation] = []
    cols = [(c, n) for c, n in changed_by_column
            if any(f(ltypes[c], rtypes[c]) for f in (_is_text, _is_time, _is_number))]
    if cols:
        inner = ", ".join(f"({preds[c]}) AS d{i}, l.{_q(c)} AS a{i}, r.{_q(c)} AS b{i}"
                          for i, (c, _) in enumerate(cols))
        outer = ", ".join(f"d{i}, CASE WHEN d{i} THEN a{i} END AS a{i}, "
                          f"CASE WHEN d{i} THEN b{i} END AS b{i}" for i in range(len(cols)))
        any_d = " OR ".join(f"d{i}" for i in range(len(cols)))
        try:
            con.execute(f"CREATE OR REPLACE TABLE {_CELLS} AS SELECT {outer} FROM "
                        f"(SELECT {inner} FROM l JOIN r ON {key_join}) WHERE {any_d}")
            for i, (c, n) in enumerate(cols):
                lt, rt = ltypes[c], rtypes[c]
                if _is_text(lt, rt):
                    items += _text(run, i, c, n)
                elif _is_time(lt, rt):
                    items += _shifts(run, i, c, n, lt, rt, sides, notes)
                else:
                    items += _numbers(run, i, c, n, lt, rt)
        finally:
            con.execute(f"DROP TABLE IF EXISTS {_CELLS}")
    text_keys = [k for k in key if _is_text(ltypes[k], rtypes[k])]
    if text_keys and any(unmatched.values()):
        items += _keys(run, key, text_keys, ltypes, rtypes, key_join, same, unmatched, sides, notes)
    return Explanations(items=tuple(items), notes=tuple(notes))
