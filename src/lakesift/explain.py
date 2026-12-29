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
_LENGTHS = "__lsr_lengths"
_GROUPS = "__lsr_groups"
_LIMIT = 10**36  # 10^18 in units of 10^-18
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
    """Every pattern in one pass over the cells, counted by the length a value may be cut to."""
    # lower() keeps the number of characters, so only texts of one length can differ in case only.
    fold = "(length(ra) = length(rb) AND ra <> rb AND lower(ra) = lower(rb))"
    space = "(a <> b AND ra = rb)"
    short = "CASE cut WHEN 'right' THEN b WHEN 'left' THEN a END"
    out = []
    try:
        run.con.execute(
            f"CREATE OR REPLACE TABLE {_LENGTHS} AS "
            f"WITH x AS NOT MATERIALIZED (SELECT a{i} AS a, b{i} AS b, {_rtrim(f'a{i}')} AS ra, "
            f"{_rtrim(f'b{i}')} AS rb FROM {_CELLS} WHERE d{i}), "
            f"y AS NOT MATERIALIZED (SELECT a, b, {space} AS s, {fold} AS f, "
            f"CASE WHEN a = b OR ra = rb THEN NULL WHEN b <> '' AND starts_with(a, b) THEN 'right' "
            f"WHEN a <> '' AND starts_with(b, a) THEN 'left' END AS cut FROM x) "
            f"SELECT cut, length({short}) AS characters, strlen({short}) AS bytes, count(*) AS c, "
            f"count(*) FILTER (WHERE s) AS s, "
            f"count(*) FILTER (WHERE s AND length(a) > length(b)) AS s_left, "
            f"count(*) FILTER (WHERE s AND length(a) < length(b)) AS s_right, "
            f"count(*) FILTER (WHERE f) AS f, "
            f"count(*) FILTER (WHERE f AND lower(a) = lower(b)) AS f_case, "
            f"count(*) FILTER (WHERE a IS NULL AND b = '') AS lnull, "
            f"count(*) FILTER (WHERE b IS NULL AND a = '') AS rnull FROM y GROUP BY 1, 2, 3")
        s, s_left, s_right, f, c, lnull, rnull = (int(v or 0) for v in run.row(
            "SELECT sum(s), sum(s_left), sum(s_right), sum(f), sum(f_case), sum(lnull), sum(rnull) "
            f"FROM {_LENGTHS}"))
        if s:
            side = "left" if s_left == s else "right" if s_right == s else None
            out.append(Explanation(TRAILING_SPACE, s, n, col, side))
        if c:
            out.append(Explanation(CASE, c, n, col))
        if f > c:
            out.append(Explanation(CASE_AND_TRAILING_SPACE, f - c, n, col))
        for k, side in ((lnull, "left"), (rnull, "right")):
            if k:
                out.append(Explanation(NULL_VS_EMPTY, k, n, col, side))
        for side in ("right", "left"):
            best = None
            for unit in ("characters", "bytes"):
                got = run.rows(f"SELECT {unit} AS n, sum(c) AS c FROM {_LENGTHS} WHERE cut = '{side}' "
                               "GROUP BY 1 ORDER BY c DESC, n DESC LIMIT 1")
                if got and (best is None or got[0][1] > best[1]):
                    best = (int(got[0][0]), int(got[0][1]), unit)
            if best and _enough(best[1], n):
                out.append(Explanation(TRUNCATED_TEXT, best[1], n, col, side,
                                       {"length": best[0], "unit": best[2]}))
    finally:
        run.con.execute(f"DROP TABLE IF EXISTS {_LENGTHS}")
    return out


def _has_decimals(t: str) -> bool:
    return rules.num_kind(t) == "float" or bool(rules.decimal_scale(t))


def _numbers(run: _Run, i: int, col: str, n: int, lt: str, rt: str) -> list[Explanation]:
    """Values as whole numbers of 10^-18, from their printed digits (a float's shortest form).
    Left out: 10^18 and above, and values with more than 18 decimal places.

    The digits are read as a whole number, not cast to DECIMAL: DuckDB 1.5 needs a microsecond
    for each such cast. The steps stay inlined: DuckDB 2.0 is several times slower at reading a
    materialized one back."""
    if not (_has_decimals(lt) or _has_decimals(rt)):
        return []

    def parts(x: str, t: str, s: str) -> str:
        """The digits before an exponent, and the exponent."""
        if rules.num_kind(t) != "float":
            return f"CAST({x} AS VARCHAR) AS m{s}, 0 AS e{s}"
        v = f"CAST({x} AS VARCHAR)"
        return (f"split_part({v}, 'e', 1) AS m{s}, CASE WHEN contains({v}, 'e') THEN "
                f"CAST(replace(split_part({v}, 'e', 2), '+', '') AS INTEGER) ELSE 0 END AS e{s}")

    def trim(s: str) -> str:
        return f"CASE WHEN contains(m{s}, '.') THEN rtrim(m{s}, '0') ELSE m{s} END AS m{s}, e{s}"

    def places(s: str) -> str:
        after = f"CASE WHEN contains(m{s}, '.') THEN strlen(m{s}) - strpos(m{s}, '.') ELSE 0 END"
        return f"m{s}, {after} - e{s} AS z{s}"

    def whole(s: str) -> str:
        return (f"TRY_CAST(replace(m{s}, '.', '') || repeat('0', CAST(18 - z{s} AS INTEGER)) "
                f"AS HUGEINT) AS w{s}, greatest(z{s}, 0) AS p{s}")

    # At 1 or more apart no pattern fits. This compares doubles, not the printed digits, so it
    # leaves room: a FLOAT prints 7 to 9 digits and may be that far from them (123456792 prints
    # as 123456790.0).
    room = "1e-6" if "FLOAT" in (lt, rt) else "1e-14"
    da, db = f"CAST(a{i} AS DOUBLE)", f"CAST(b{i} AS DOUBLE)"
    close = (f"CASE WHEN abs({da}) < 1.1e18 AND abs({db}) < 1.1e18 "
             f"THEN abs({da} - {db}) <= 2 + abs({da}) * {room} ELSE FALSE END")
    cut, near = "(abs(v) <= abs(w) AND abs(w - v) < unit)", "(2 * abs(w - v) <= unit)"
    got = run.rows(
        f"WITH x1 AS NOT MATERIALIZED (SELECT {parts(f'a{i}', lt, 'a')}, {parts(f'b{i}', rt, 'b')} "
        f"FROM {_CELLS} WHERE d{i} AND {close}), "
        f"x2 AS NOT MATERIALIZED (SELECT {trim('a')}, {trim('b')} FROM x1), "
        f"x3 AS NOT MATERIALIZED (SELECT {places('a')}, {places('b')} FROM x2), "
        f"x4 AS NOT MATERIALIZED (SELECT {whole('a')}, {whole('b')} FROM x3 WHERE za <= 18 AND zb <= 18 "
        f"AND za > -18 AND zb > -18 AND greatest(za, 0) <> greatest(zb, 0)), "
        f"x5 AS NOT MATERIALIZED (SELECT pb < pa AS on_right, CASE WHEN pb < pa THEN wa ELSE wb END AS w, "
        f"CASE WHEN pb < pa THEN wb ELSE wa END AS v, least(pa, pb) AS q, "
        f"CAST('1' || repeat('0', CAST(18 - least(pa, pb) AS INTEGER)) AS HUGEINT) AS unit FROM x4 "
        f"WHERE abs(wa) < {_LIMIT} AND abs(wb) < {_LIMIT}) "
        f"SELECT on_right, count(*) FILTER (WHERE {cut}), count(*) FILTER (WHERE {near}), "
        f"count(*) FILTER (WHERE {cut} OR {near}), max(q) FILTER (WHERE {cut} OR {near}) "
        f"FROM x5 GROUP BY 1 ORDER BY 1 DESC")
    return [Explanation(FEWER_DECIMALS, k, n, col, "right" if on_right else "left",
                        {"decimals": int(s), "cut": c, "rounded": r})
            for on_right, c, r, k, s in got if k and _enough(k, n, 1)]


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
    """A key is *folded* without its case and trailing whitespace. Two keys that fold to the same
    text differ from each other, so at least one of them is not its own folded form: a side where
    every key is (``u`` nowhere true) has no such pair, and most joins need not run."""
    tables = {"left": ("__lsr_lk", "l", "r"), "right": ("__lsr_rk", "r", "l")}
    near = {"left": "__lsr_lc", "right": "__lsr_rc"}  # unmatched keys with a twin on the other side
    others = [k for k in key if k not in text_keys]
    nf = range(len(text_keys))

    def folded(x: str) -> str:
        return f"lower({_rtrim(x)})"

    def unfolded(x: str) -> str:
        return "(" + " OR ".join(f"{folded(f'{x}.{_q(k)}')} <> {x}.{_q(k)}" for k in text_keys) + ")"

    out: list[Explanation] = []
    try:
        some = {}
        for side, (t, me, other) in tables.items():
            sel = [f"{me}.{_q(k)}" for k in key]
            sel += [f"{folded(f'{me}.{_q(k)}')} AS __f{j}" for j, k in enumerate(text_keys)]
            run.con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT {', '.join(sel)} FROM {me} "
                            f"ANTI JOIN {other} ON {key_join}")
            some[side], = run.row(f"SELECT count(*) FROM {t} WHERE "
                                  + " OR ".join(f"__f{j} <> {_q(k)}" for j, k in enumerate(text_keys)))
        if all(unmatched.values()) and any(some.values()):
            def on(side: str, fold: Callable[[str], str] | None) -> str:
                mt, it = (ltypes, rtypes) if side == "left" else (rtypes, ltypes)
                eq = ([f"m.__f{j} = o.__f{j}" for j in nf] if fold is None else
                      [f"{fold(f'm.{_q(k)}')} = {fold(f'o.{_q(k)}')}" for k in text_keys])
                return " AND ".join(eq + [same(f"m.{_q(k)}", f"o.{_q(k)}", mt[k], it[k]) for k in others])

            for side, its in (("left", "__lsr_rk"), ("right", near["left"])):
                run.con.execute(f"CREATE OR REPLACE TABLE {near[side]} AS SELECT m.* FROM "
                                f"{tables[side][0]} m SEMI JOIN {its} o ON {on(side, None)}")
            padded = " OR ".join(f"{_rtrim(_q(k))} <> {_q(k)}" for k in text_keys)
            cased = " OR ".join(f"lower({_q(k)}) <> {_q(k)}" for k in text_keys)
            facts = {side: run.row(f"SELECT count(*), count(*) FILTER (WHERE {padded}), "
                                   f"count(*) FILTER (WHERE {cased}) FROM {t}") for side, t in near.items()}
            any_padded, any_cased = (any(f[j] for f in facts.values()) for j in (1, 2))
            for side, its in (("left", near["right"]), ("right", near["left"])):
                mine, either = near[side], facts[side][0]
                s = c = 0
                if not any_cased:  # then whitespace is all the twins can differ in, and the reverse
                    s = either
                elif not any_padded:
                    c = either
                elif either:
                    spaced = f"JOIN {its} o ON {on(side, _rtrim)}"
                    s, = run.row(f"SELECT count(*) FROM {mine} m SEMI {spaced}")
                if either > s + c:
                    c, = run.row(f"SELECT count(*) FROM (SELECT m.* FROM {mine} m ANTI {spaced}) m "
                                 f"SEMI JOIN {its} o ON {on(side, 'lower({})'.format)}")
                for kind, k in ((TRAILING_SPACE, s), (CASE, c), (CASE_AND_TRAILING_SPACE, either - s - c)):
                    if k:
                        out.append(Explanation(kind, k, unmatched[side], None, side,
                                               {"key": list(text_keys)}))
        for side, view, read in (("left", sides.left, "l_all"), ("right", sides.right, "r_all")):
            mine = tables[side][0]
            if not unmatched[side]:
                continue
            if view is None:
                notes.append(f"keys on the {side} that differ only in case or trailing whitespace "
                             "were looked for only among the rows read from the database "
                             "(--engine sql reads them all)")
            source = f"{view or read} x"
            rows, loose = run.row(f"SELECT count(*), count(*) FILTER (WHERE {unfolded('x')}) FROM {source}")
            if not loose:
                continue
            # First the groups of more than one row by a hash, which may put too many together,
            # then their keys themselves.
            xf = [folded(f"x.{_q(k)}") for k in text_keys]
            h = f"hash({', '.join(xf + [f'x.{_q(k)}' for k in others])})"
            mh = f"hash({', '.join([f'm.__f{j}' for j in nf] + [f'm.{_q(k)}' for k in others])})"
            few = f" WHERE {h} IN (SELECT {mh} FROM {mine} m)" if unmatched[side] * 4 < rows else ""
            run.con.execute(f"CREATE OR REPLACE TABLE {_GROUPS} AS SELECT {h} AS h FROM {source}{few} "
                            f"GROUP BY 1 HAVING count(*) > 1 AND bool_or({unfolded('x')})")
            names = [f"f{j}" for j in nf] + [f"o{j}" for j in range(len(others))]
            each = [f"x.{_q(k)}" for k in text_keys] + [f"{e} AS f{j}" for j, e in enumerate(xf)]
            each += [f"x.{_q(k)} AS o{j}" for j, k in enumerate(others)]
            back = [f"g.f{j} = m.__f{j}" for j in nf]
            back += [f"g.o{j} IS NOT DISTINCT FROM m.{_q(k)}" for j, k in enumerate(others)]
            k, = run.row(
                f"SELECT count(*) FROM {mine} m SEMI JOIN (SELECT {', '.join(names)} FROM "
                f"(SELECT DISTINCT {', '.join(each)} FROM {source} WHERE {h} IN (SELECT h FROM {_GROUPS})) "
                f"GROUP BY {', '.join(names)} HAVING count(*) > 1) g ON {' AND '.join(back)}")
            if k:
                out.append(Explanation(KEY_COLLISION, k, unmatched[side], None, side,
                                       {"key": list(text_keys), "every_row_checked": view is not None}))
    finally:
        for t in (*(t for t, _, _ in tables.values()), *near.values(), _GROUPS):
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
