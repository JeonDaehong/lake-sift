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

"""diff engine — takes key/options and compares via DuckDB SQL.

Python only generates/orchestrates SQL; the heavy comparison is delegated entirely to
DuckDB. NULL-equality comparison (treating `NULL == NULL` as equal) is handled by SQL's
`IS [NOT] DISTINCT FROM`. Floats use exact-match comparison in v0 — numeric tolerance is
in v0.2.

Memory: row/cell deltas are not materialized into Python lists. Counts are computed
first with aggregate queries, and the actual rows/cells are streamed in batches through a
DuckDB cursor when `DiffResult` accesses them. Because of this the result owns a live
connection, so using it as a context manager is the safe choice.
"""

from __future__ import annotations

import math
import re
from decimal import ROUND_FLOOR, Decimal
from decimal import Context as DecimalContext
from typing import TYPE_CHECKING, Any, Iterator, Mapping, Sequence

import duckdb

from lakesift import _spill, rules
from lakesift._sql import (
    exact_equals_float,
    exact_float_close,
    exact_float_within,
    exact_to_float,
    float_to_exact,
)
from lakesift._sql import quote_identifier as _q
from lakesift.result import CellChange, DiffResult, ExactText, SchemaChange, calendar_note

if TYPE_CHECKING:
    from lakesift.sources.base import Source

# Number of rows pulled from a cursor at once. Too small = round-trip cost, too large = memory.
_BATCH = 2048


# DuckDB's own default is 80% of RAM. The cell-change join builds a hash table holding every
# compared column of one side (~2.2 GB for 10M rows x 7 columns), so without a cap a big diff
# can take most of a CI runner's memory. Over the cap DuckDB spills to disk instead: measured on
# 10M rows, 2 GB costs ~20% time (7.4 s -> 9.0 s), 1 GB ~60% (12.1 s).
DEFAULT_MEMORY_LIMIT = "2GB"


def connect(memory_limit: str | None = DEFAULT_MEMORY_LIMIT) -> "duckdb.DuckDBPyConnection":
    """An in-memory DuckDB connection with session settings pinned for reproducibility.

    TimeZone is fixed to UTC: DuckDB otherwise uses the host's zone to relate TIMESTAMP and
    TIMESTAMPTZ (and to render TIMESTAMPTZ), so the same inputs would diff differently on a
    UTC CI runner and on a laptop elsewhere. A naive TIMESTAMP is therefore read as UTC.

    ``memory_limit`` (e.g. ``"2GB"``) caps DuckDB's memory; ``None`` keeps DuckDB's default (80% of
    RAM). Work beyond it spills to a directory of this connection's own in the system temp
    directory: close it with `lakesift._spill.close`, which removes that directory.
    """
    con = duckdb.connect()
    # GLOBAL so the cursors DiffResult opens for streaming inherit it too.
    con.execute("SET GLOBAL TimeZone = 'UTC'")
    # In `python -c`, a notebook or a prompt DuckDB draws one on stdout, in the middle of a report
    # written there. Cursors never have it.
    con.execute("SET enable_progress_bar = false")
    if memory_limit is not None:
        try:
            con.execute("SET GLOBAL memory_limit = ?", [str(memory_limit)])
        except duckdb.Error as exc:
            con.close()
            raise DiffError(f"invalid memory limit {memory_limit!r}: {exc}") from None
    try:
        _spill.attach(con)
    except OSError as exc:
        con.close()
        raise DiffError(f"cannot make a directory for temporary files: {exc}") from None
    return con


class DiffError(Exception):
    """An error that prevents comparison (mapped to exit code 2 in the CLI)."""


def _schema_of(rel: "duckdb.DuckDBPyRelation") -> dict[str, str]:
    """Relation column name -> type string (preserving input order)."""
    return {name: str(t) for name, t in zip(rel.columns, rel.types)}


def _schema_of_arrow(con, arrow_schema) -> dict[str, str]:
    """DuckDB type dict for a pyarrow.Schema, without reading data.

    An empty Arrow table carries the schema through DuckDB, so the type strings match how
    real relations report theirs (both go through the same engine).
    """
    from lakesift.sources._exact import exact_schema

    return _schema_of(con.from_arrow(exact_schema(arrow_schema).empty_table()))


def _probe_schema(con, source: "Source") -> dict[str, str]:
    """Get the source's column name -> type without reading data (when possible).

    If the source provides `arrow_schema()`, derive DuckDB types from an empty Arrow
    table (Iceberg/Delta: metadata only, no full scan). Parquet gives a lazy relation, so
    only the footer is read (`to_relation` would copy a remote file whole). Otherwise read
    from the `to_relation` relation. Either way the type strings are unified to DuckDB's
    representation, so left/right comparison stays consistent.
    """
    duckdb_schema = getattr(source, "duckdb_schema", None)
    if duckdb_schema is not None:  # a database: its catalog, no rows read
        return dict(duckdb_schema())
    arrow_schema = getattr(source, "arrow_schema", None)
    if arrow_schema is not None:
        return _schema_of_arrow(con, arrow_schema())
    lazy_relation = getattr(source, "lazy_relation", None)
    if lazy_relation is not None:
        return _schema_of(lazy_relation(con))
    return _schema_of(source.to_relation(con))


def _first_row(con, sql: str, params: Sequence[Any] | None = None) -> tuple | None:
    """The first row of a query, reading the result to its end.

    DuckDB 2.x refuses other work on a connection whose last result was not read to the
    end, and `fetchone()` on a one-row result leaves it unfinished."""
    rows = con.execute(sql, params).fetchall() if params else con.execute(sql).fetchall()
    return rows[0] if rows else None


def _has_duplicate_keys(con, view: str, key: Sequence[str]) -> bool:
    cols = ", ".join(_q(k) for k in key)
    sql = f"SELECT 1 FROM {view} GROUP BY {cols} HAVING count(*) > 1 LIMIT 1"
    return _first_row(con, sql) is not None


def _null_key_count(con, view: str, key: Sequence[str]) -> int:
    """Rows whose key has a NULL in any key column."""
    cond = " OR ".join(f"{_q(k)} IS NULL" for k in key)
    return int(_first_row(con, f"SELECT count(*) FROM {view} WHERE {cond}")[0])


def _anti_join(select: str, outer: str, inner: str, on: str) -> str:
    """SQL selecting `outer` rows with no `on`-matching row in `inner` (the rows only
    on the `outer` side). Used for both the added/removed counts and their streamed rows."""
    return f"SELECT {select} FROM {outer} ANTI JOIN {inner} ON {on}"


def _schema_changes(
    lschema: dict[str, str], rschema: dict[str, str], *, compare_types: bool = True
) -> list[SchemaChange]:
    """Column-level schema delta: removed/type-changed (left order), then added (right only).

    With `compare_types=False`, only column presence is compared (no `type_changed`) — a
    purely structural check, useful when the right-hand types are best-effort predictions.
    """
    changes: list[SchemaChange] = []
    for col, t in lschema.items():
        if col not in rschema:
            changes.append(SchemaChange(col, "removed", old_type=t))
        elif compare_types and rschema[col] != t:
            changes.append(SchemaChange(col, "type_changed", old_type=t, new_type=rschema[col]))
    for col, t in rschema.items():
        if col not in lschema:
            changes.append(SchemaChange(col, "added", new_type=t))
    return changes


# The comparison rules live in lakesift.rules; this module turns them into DuckDB SQL.
_family = rules.family
_num_kind = rules.num_kind
_DECIMAL = rules.DECIMAL_TYPE


def _as_text(expr: str) -> str:
    return f"CAST({expr} AS VARCHAR)"


def _same(a: str, b: str, ta: str, tb: str) -> str:
    """SQL that is TRUE when value `a` (type `ta`) equals `b` (type `tb`); NULL equals NULL.

    Same type: `IS NOT DISTINCT FROM` (so NaN equals NaN and -0.0 equals 0.0). Different
    numeric or temporal types: DuckDB would compare BIGINT with DOUBLE as doubles, where
    2**53 + 1 equals 2**53. Instead each value must convert to the other's type and back
    unchanged; a conversion that fails or rounds makes them different. Anything else of
    different types is compared as text.
    """
    rule = rules.value_rule(ta, tb)
    if rule == rules.EXACT:
        return f"{a} IS NOT DISTINCT FROM {b}"
    mixed = _exact_and_float(a, ta, b, tb)
    if rule == rules.ROUND_TRIP and mixed:
        x, xt, f, ft = mixed
        return exact_equals_float(x, xt, _scale(xt), f, ft)
    if rule == rules.ROUND_TRIP:
        return (
            f"({_try_cast(a, ta, tb)} IS NOT DISTINCT FROM {b} "
            f"AND {_try_cast(b, tb, ta)} IS NOT DISTINCT FROM {a})"
        )
    return f"{_as_text(a)} IS NOT DISTINCT FROM {_as_text(b)}"


_EXACT_KINDS = ("int64", "int128", "decimal")


def _scale(t: str) -> int:
    return rules.decimal_scale(t) or 0


def _exact_and_float(a: str, ta: str, b: str, tb: str):
    """(exact expr, its type, float expr, its type) when one side is an integer or decimal and
    the other a float, else None."""
    ka, kb = _num_kind(ta), _num_kind(tb)
    if ka in _EXACT_KINDS and kb == "float":
        return a, ta, b, tb
    if kb in _EXACT_KINDS and ka == "float":
        return b, tb, a, ta
    return None


# TIMESTAMP_NS holds int64 nanoseconds since the epoch; these are the first and last
# microseconds inside that range.
_NS_FIRST_US = "1677-09-21 00:12:43.145225"
_NS_LAST_US = "2262-04-11 23:47:16.854775"


def _try_cast(expr: str, src: str, dst: str) -> str:
    """TRY_CAST that yields NULL for every value it cannot convert.

    DuckDB 1.x raises, instead of returning NULL, when a timestamp outside the
    TIMESTAMP_NS range (years 1677-2262) is cast to TIMESTAMP_NS, so such values are kept
    out first (infinite ones convert). The range check goes through a microsecond TIMESTAMP:
    in DuckDB 2.x, functions such as epoch_us() on a TIMESTAMP_S or TIMESTAMP_MS convert to
    TIMESTAMP_NS themselves and fail the same way."""
    ks, kd = _num_kind(src), _num_kind(dst)
    if ks in ("int64", "int128", "decimal") and kd == "float":
        return exact_to_float(expr, dst)
    if ks == "float" and kd in ("int64", "int128", "decimal"):
        return float_to_exact(expr, dst, _scale(dst))
    if dst.upper() == "TIMESTAMP_NS" and src.upper().startswith("TIMESTAMP"):
        # Before 1.5.4 DuckDB has no cast from TIMESTAMPTZ to TIMESTAMP_NS; through TIMESTAMP it
        # is the same instant, the session being in UTC.
        us = f"CAST({expr} AS TIMESTAMP)"
        whole = us if src.upper() == "TIMESTAMP WITH TIME ZONE" else expr
        return (
            f"CASE WHEN {us} BETWEEN TIMESTAMP '{_NS_FIRST_US}' "
            f"AND TIMESTAMP '{_NS_LAST_US}' OR NOT isfinite({us}) "
            f"THEN TRY_CAST({whole} AS {dst}) END"
        )
    if src.upper() == "TIMESTAMP_NS" and dst.upper() == "TIMESTAMP WITH TIME ZONE":
        return f"TRY_CAST(CAST({expr} AS TIMESTAMP) AS {dst})"  # no direct cast there either
    return f"TRY_CAST({expr} AS {dst})"


def _within(a: str, b: str, ta: str, tb: str, tol: float) -> str:
    """SQL that is TRUE when non-NULL numbers `a` and `b` differ by at most `tol`, FALSE
    otherwise (never NULL, never an error).

    Every value is taken exactly, as stored, and `tol` as the decimal it is written as
    (`repr`). Integers and decimals are subtracted exactly; an integer or decimal against a
    float is decided exactly from the float's printed digits (`exact_float_within`). Two
    floats are subtracted as doubles: both are exact, and the subtraction is exact when they
    are within a factor 2 of each other (any difference that could be within tolerance of
    values above 2 * tol), else rounded by half a unit of the difference; `tol` is then the
    double nearest to it. So only a difference within about 1e-16 (relative) of `tol` can go
    either way, and no digit is lost.
    """
    ka, kb = _num_kind(ta), _num_kind(tb)
    if ka == kb == "int64":
        bound = min(math.floor(tol), 2**100)
        return f"abs(CAST({a} AS HUGEINT) - CAST({b} AS HUGEINT)) <= CAST({bound} AS HUGEINT)"
    if {ka, kb} <= {"int64", "decimal"}:
        scale = max(int(_DECIMAL.fullmatch(t.upper()).group(2)) for t in (ta, tb) if _DECIMAL.fullmatch(t.upper()))
        dec = f"DECIMAL(38,{scale})"
        # Both sides go to DECIMAL(38, larger scale). A value that does not fit there
        # cannot be subtracted exactly, so it is never within tolerance. Same signs are
        # subtracted (that cannot overflow); opposite signs are tested as
        # |x| <= bound - |y|, which cannot overflow either. CASE evaluates only the
        # branch it takes.
        ctx = DecimalContext(prec=200, rounding=ROUND_FLOOR)
        ulp = Decimal(1).scaleb(-scale)
        top = ctx.subtract(ctx.power(Decimal(10), 38 - scale), ulp)
        tol_dec = Decimal(repr(float(tol)))
        bound = ctx.quantize(top if ctx.compare(tol_dec, top) > 0 else tol_dec, ulp)
        x, y = f"TRY_CAST({a} AS {dec})", f"TRY_CAST({b} AS {dec})"
        if ctx.compare(tol_dec, ctx.multiply(top, 2)) >= 0:
            # Wider than any two values of the type can be apart.
            return f"COALESCE({x} IS NOT NULL AND {y} IS NOT NULL, FALSE)"
        # Between `top` and 2 * `top` the bound is capped at `top`: two values of opposite
        # signs that are really within tolerance may then be called different, never the
        # other way round.
        lim = f"CAST('{bound:f}' AS {dec})"
        return (
            f"COALESCE(CASE WHEN {x} IS NULL OR {y} IS NULL THEN FALSE "
            f"WHEN ({x} >= 0) = ({y} >= 0) THEN abs({x} - {y}) <= {lim} "
            f"ELSE abs({x}) <= {lim} - abs({y}) END, FALSE)"
        )

    mixed = _exact_and_float(a, ta, b, tb)
    if mixed:
        x, xt, f, _ = mixed
        return exact_float_within(x, _scale(xt), f, Decimal(repr(float(tol))))

    def as_double(expr: str, kind: str | None, t: str) -> str:
        return f"CAST({expr} AS DOUBLE)" if kind == "float" else _try_cast(expr, t, "DOUBLE")

    def exact_double(expr: str, kind: str | None, t: str) -> str:
        d = as_double(expr, kind, t)
        if kind == "float":
            return f"isfinite({d})"
        return f"{_try_cast(d, 'DOUBLE', t)} IS NOT DISTINCT FROM {expr}"

    return (
        f"COALESCE({exact_double(a, ka, ta)} AND {exact_double(b, kb, tb)} "
        f"AND abs({as_double(a, ka, ta)} - {as_double(b, kb, tb)}) "
        f"<= CAST({float(tol)!r} AS DOUBLE), FALSE)"
    )


def _diff_pred(
    col: str,
    ltype: str,
    *,
    tolerance: float | None,
    ignore_case: bool,
    rtype: str | None = None,
) -> str:
    """SQL boolean expression that is TRUE when a cell is considered 'different'.

    The default is "not `_same`" (NULL==NULL, NaN==NaN, -0.0==0.0; values of different
    types are compared exactly, see `_same`). Options:
    - tolerance: scalar numeric columns are also equal when within `tol` (see `_within`).
    - ignore_case: scalar text columns are compared case-insensitively.
    Neither applies inside LIST/STRUCT/MAP columns: those are always compared exactly.

    When the two sides have different types from different families (e.g. VARCHAR vs
    INTEGER), the values are compared as text. Leaving it to DuckDB's implicit cast would
    coerce '01' to 1 and silently call the cell unchanged.
    """
    rtype = ltype if rtype is None else rtype
    lc, rc = f"l.{_q(col)}", f"r.{_q(col)}"
    if rules.family(ltype) != rules.family(rtype):
        lv, rv = _as_text(lc), _as_text(rc)
        if ignore_case:
            lv, rv = f"lower({lv})", f"lower({rv})"
        return f"{lv} IS DISTINCT FROM {rv}"
    same = _same(lc, rc, ltype, rtype)
    if tolerance is not None and rules.tolerance_applies(ltype, rtype):
        # different = NOT (identical — NULL==NULL, NaN==NaN, inf==inf — or both finite and
        # within tol). The finiteness guard matters: arithmetic on NaN/inf yields NaN, and
        # a NaN must never be "within tolerance" of a number.
        mixed = _exact_and_float(lc, ltype, rc, rtype)
        if mixed:
            x, xt, f, ft = mixed
            tol = Decimal(repr(float(tolerance)))
            return f"({exact_float_close(x, xt, _scale(xt), f, ft, tol)}) IS NOT TRUE"
        within = _within(lc, rc, ltype, rtype, float(tolerance))
        # IS NOT TRUE: anything but a definite "equal" is a difference, so a NULL can
        # never drop a row from the WHERE clause.
        return (
            f"( {same} OR ({lc} IS NOT NULL AND {rc} IS NOT NULL AND {within}) ) IS NOT TRUE"
        )
    if ignore_case and rules.ignore_case_applies(ltype, rtype):
        return f"lower({lc}) IS DISTINCT FROM lower({rc})"
    return f"({same}) IS NOT TRUE"


def _fetch_batched(cur) -> Iterator[tuple]:
    """Yield rows from an executed cursor in `_BATCH`-sized fetches (bounded memory)."""
    while True:
        rows = cur.fetchmany(_BATCH)
        if not rows:
            break
        yield from rows


def _needs_text(t: str) -> bool:
    """Types Python cannot hold without losing digits: datetime and time stop at
    microseconds, so TIMESTAMP_NS and TIME_NS (also inside nested types) are read as text."""
    u = t.upper()
    return "TIMESTAMP_NS" in u or "TIME_NS" in u


def _out(expr: str, t: str, name: str | None = None) -> str:
    """Select-list item for an output value (`_needs_text` types as their exact text)."""
    alias = f" AS {_q(name)}" if name is not None else ""
    return f"CAST({expr} AS VARCHAR){alias}" if _needs_text(t) else f"{expr}{alias}"


def _out_cols(alias: str, cols: Sequence[str], types: dict[str, str]) -> str:
    return ", ".join(_out(f"{alias}.{_q(c)}" if alias else _q(c), types[c], c) for c in cols)


def _text_cols(cols: Sequence[str], types: dict[str, str]) -> frozenset[str]:
    return frozenset(c for c in cols if _needs_text(types[c]))


def _stream_dicts(con, sql: str, text_cols: frozenset[str] = frozenset()):
    """Generator factory yielding each result row as a dict (fresh cursor per access).

    Values of `text_cols` arrive as text and are marked `ExactText`."""

    def factory() -> Iterator[dict[str, Any]]:
        cur = con.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        for row in _fetch_batched(cur):
            yield {c: _exact(v) if c in text_cols else v for c, v in zip(cols, row)}

    return factory


def _exact(v: Any) -> Any:
    return None if v is None else ExactText(v)


def _stream_cells(
    con,
    key: list[str],
    compare_cols: list[str],
    key_join: str,
    preds: dict[str, str],
    ltypes: dict[str, str],
    rtypes: dict[str, str],
):
    """Generator factory streaming changed cells, one cursor per column in turn.

    Each column may have different old/new types; merging into one query would coerce
    them to a common type and distort values. So we stream per-column queries in sequence
    to preserve the original types.
    """
    key_sel = _out_cols("l", key, ltypes)
    key_text = _text_cols(key, ltypes)

    def factory() -> Iterator[CellChange]:
        for c in compare_cols:
            qc = _q(c)
            sql = (
                f"SELECT {key_sel}, {_out('l.' + qc, ltypes[c], 'old_val')}, "
                f"{_out('r.' + qc, rtypes[c], 'new_val')} "
                f"FROM l JOIN r ON {key_join} "
                f"WHERE {preds[c]}"
            )
            cur = con.cursor()
            cur.execute(sql)
            old_text, new_text = _needs_text(ltypes[c]), _needs_text(rtypes[c])
            for row in _fetch_batched(cur):
                keyvals = {
                    k: _exact(row[i]) if k in key_text else row[i] for i, k in enumerate(key)
                }
                old = _exact(row[-2]) if old_text else row[-2]
                new = _exact(row[-1]) if new_text else row[-1]
                note = calendar_note(old, new)
                yield CellChange(key=keyvals, column=c, old=old, new=new, note=note)

    return factory


def _chain(*factories):
    """Generator factory yielding every row of each factory in turn."""

    def factory() -> Iterator[Any]:
        for f in factories:
            yield from f()

    return factory


# Internal column name for multiset counts; prefixed so it cannot collide with user columns.
_N = "__lakesift_n"


def _split_duplicate_keys(
    con, key: Sequence[str], proj: Sequence[str], ltypes: dict[str, str], rtypes: dict[str, str]
) -> None:
    """With duplicates allowed, route keys that repeat on either side to a multiset path.

    Registers `l`/`r` (rows whose key is unique on *both* sides — compared cell by cell as
    usual) and `lm`/`rm` (`proj` + multiplicity for rows of the repeated keys). A repeated
    key has no well-defined cell pairing, so those rows are compared as multisets: a row
    surplus on one side is a removal/addition, however the rows are ordered.

    Each side's repeated keys are kept in their own type (a UNION of both sides would
    coerce them to one type and could merge keys that differ).
    """
    kcols = ", ".join(_q(k) for k in key)
    for side in ("l", "r"):
        con.execute(
            f"CREATE OR REPLACE VIEW {side}dk AS "
            f"SELECT {kcols} FROM {side}_all GROUP BY {kcols} HAVING count(*) > 1"
        )
    types = {"l": ltypes, "r": rtypes}
    for side, other in (("l", "r"), ("r", "l")):
        own = " AND ".join(f"a.{_q(k)} IS NOT DISTINCT FROM d.{_q(k)}" for k in key)
        cross = " AND ".join(
            _same(f"a.{_q(k)}", f"e.{_q(k)}", types[side][k], types[other][k]) for k in key
        )
        repeated = (
            f"(EXISTS (SELECT 1 FROM {side}dk d WHERE {own}) "
            f"OR EXISTS (SELECT 1 FROM {other}dk e WHERE {cross}))"
        )
        con.execute(
            f"CREATE OR REPLACE VIEW {side} AS SELECT a.* FROM {side}_all a WHERE NOT {repeated}"
        )
        pcols = ", ".join("a." + _q(c) for c in proj)
        con.execute(
            f"CREATE OR REPLACE VIEW {side}m AS "
            f"SELECT {pcols}, count(*) AS {_N} FROM {side}_all a WHERE {repeated} GROUP BY {pcols}"
        )


def _surplus_sql(
    outer: str,
    inner: str,
    proj: Sequence[str],
    select: str,
    otypes: dict[str, str],
    itypes: dict[str, str],
) -> str:
    """Rows of multiset `outer` in excess of `inner`, repeated by the excess count.

    `select` is `count`-mode (`"count"` -> total surplus) or row mode (anything else).
    Rows match by `_same` on every column, so values of different types match exactly."""
    on = " AND ".join(
        _same(f"o.{_q(c)}", f"i.{_q(c)}", otypes[c], itypes[c]) for c in proj
    )
    ocols = ", ".join(f"o.{_q(c)}" for c in proj)
    excess = (
        f"SELECT {ocols}, o.{_N} - coalesce(i.{_N}, 0) AS __d "
        f"FROM {outer} o LEFT JOIN {inner} i ON {on}"
    )
    if select == "count":
        return f"SELECT coalesce(sum(__d), 0) FROM ({excess}) WHERE __d > 0"
    cols = _out_cols("", proj, otypes)
    return (
        f"SELECT {cols} FROM (SELECT *, unnest(range(__d)) AS __i "
        f"FROM ({excess}) WHERE __d > 0)"
    )


def _explainer(con, *, sides, **facts):
    """What `DiffResult.explanations` calls: `lakesift.explain` on a cursor of its own. It
    describes a finished comparison, so its failure is reported, not raised."""
    from lakesift.explain import Explanations, explain

    def run():
        try:
            return explain(con.cursor(), sides=sides, same=_same, **facts)
        except duckdb.Error as e:
            # the message could quote a value
            return Explanations(status="failed", why=f"DuckDB raised {type(e).__name__}")

    return run


def _change_stats(
    con, key_join: str, compare_cols: list[str], preds: dict[str, str],
    exact: dict[str, str] | None = None,
) -> tuple[int, int, list[tuple[str, int]], dict[str, int]]:
    """Compute (changed_rows, changed_cells, changed_by_column, evened) over keys present on
    both sides. `exact` holds the predicate without any option for the columns an option such as
    a tolerance applies to; `evened` is how many of their cells differ by it only.

    A single aggregate scan yields the changed-row count plus each column's changed-cell
    count; the per-column counts are summed for the total and sorted (desc, dropping zeros)
    for `changed_by_column`. Returns zeros when there are no comparable columns.
    """
    if not compare_cols:
        return 0, 0, [], {}
    exact = exact or {}
    any_diff = " OR ".join(f"({preds[c]})" for c in compare_cols)
    # Pull each column's changed-cell count in the same scan (sum totals in Python).
    per_col = ", ".join(
        f"COALESCE(sum(({preds[c]})::INT), 0) AS col{i}" for i, c in enumerate(compare_cols)
    )
    per_exact = "".join(
        f", COALESCE(sum(({p})::INT), 0) AS exact{i}" for i, p in enumerate(exact.values())
    )
    row = _first_row(
        con, f"SELECT count(*) FILTER (WHERE {any_diff}) AS cr, {per_col}{per_exact} "
             f"FROM l JOIN r ON {key_join}"
    )
    per_counts = [int(x) for x in row[1:1 + len(compare_cols)]]
    by_col = dict(zip(compare_cols, per_counts))
    evened = {c: int(n) - by_col[c] for c, n in zip(exact, row[1 + len(compare_cols):])}
    changed_by_column = sorted(
        ((c, n) for c, n in zip(compare_cols, per_counts) if n > 0),
        key=lambda t: t[1],
        reverse=True,
    )
    return int(row[0]), sum(per_counts), changed_by_column, evened


def schema_diff(left: "Source", right: "Source", *, compare_types: bool = True) -> DiffResult:
    """Compare only the *schemas* of two sources — no key, no data read.

    Returns a `DiffResult` carrying just `schema_changes` (added / removed / type-changed
    columns); its row/cell streams are empty. Each side's schema is obtained through the
    cheap probe (`arrow_schema()` when the source provides it, otherwise the relation's
    footer), so Iceberg/Delta touch metadata only and nothing is materialized.

    This is the pre-execution / contract gate: point it at a produced-vs-expected schema
    (e.g. a freshly built table vs the live one, or a predicted schema) to catch a dropped
    or retyped column *before* running the pipeline or reading a single row. The result
    owns no live connection, so it does not need to be closed (though `with` is harmless).

    With `compare_types=False`, only column presence is compared (added/removed, no
    type_changed) — a purely structural gate, appropriate when one side's types are
    best-effort predictions (e.g. a `SqlSchemaSource`).
    """
    con = connect()  # only used to normalize types; closed right away.
    try:
        lschema = _probe_schema(con, left)
        rschema = _probe_schema(con, right)
    finally:
        _spill.close(con)
        for src in (left, right):
            if _is_database(src):
                src.close()
    return DiffResult(
        key=[], schema_changes=_schema_changes(lschema, rschema, compare_types=compare_types)
    )


ENGINES = ("auto", "sql", "bucket")


def _stamp(src: "Source") -> dict:
    """The source's version (`version_stamp()`), or why it has none to check."""
    fn = getattr(src, "version_stamp", None)
    if fn is None:
        return {"kind": type(src).__name__, "checked_by": None,
                "why": "this source gives no version to check"}
    try:
        return fn()
    except Exception as e:
        return {"kind": type(src).__name__, "checked_by": None,
                "why": f"cannot read its version ({type(e).__name__})"}


def _check_inputs(before: dict, sources: dict) -> dict:
    """Compare each side's version now with the one taken before the comparison.

    ``status``: "changed" when a side's version moved (the result may mix two versions; an
    error), "unchecked" when a side could not be checked, else "unchanged". Each side says how
    it was checked (``checked_by``) and whether it was read once or by every query."""
    out: dict[str, Any] = {}
    for side, src in sources.items():
        b = before[side]
        info = {k: v for k, v in b.items() if k != "files"}
        files = b.get("files")
        if b.get("checked_by") is not None and files is not None and (
            not files or any(None in f for f in files)
        ):
            info.update(checked_by=None, why="cannot read the size and time of its files")
        if info.get("checked_by") is None:
            info["unchanged"] = None
        else:
            now = _stamp(src)
            if now.get("checked_by") is None:  # not known to have changed, only not checked
                info.update(checked_by=None, why=f"after the comparison: {now.get('why')}")
                info["unchanged"] = None
            else:
                info["unchanged"] = now == b
        out[side] = info
    states = [out[s]["unchanged"] for s in out]
    status = "changed" if False in states else "unchecked" if None in states else "unchanged"
    return {"status": status, **out}


# Above this share of differing buckets every row is compared anyway (a scattered change
# touches nearly every bucket, and filtering by bucket then only adds work).
_BUCKET_ALL_RATIO = 0.3
# Rows per bucket the scan aims for (tests set it low to get many buckets from small tables).
_BUCKET_ROWS = 2000


def _bucket_prefilter(con, key: list[str], compare_cols: list[str], allow_duplicates: bool) -> dict:
    """Bucket-scan views `l_src`/`r_src` and define `l_all`/`r_all` as the rows of the differing
    buckets. Returns the engine report for `DiffResult.engine`.

    NULL keys and (without allow_duplicates) duplicate keys are counted over all rows by the scan
    itself, since the later checks only see the rows kept."""
    from lakesift.engine import DuckDBSide, EngineError, EngineOptions, scan_buckets

    def all_rows(reason: str | None, used: str) -> dict:
        con.execute("CREATE OR REPLACE VIEW l_all AS SELECT * FROM l_src")
        con.execute("CREATE OR REPLACE VIEW r_all AS SELECT * FROM r_src")
        return {"requested": "bucket", "used": used, "reason": reason}

    left, right = DuckDBSide(con, "l_src"), DuckDBSide(con, "r_src")
    try:
        scan = scan_buckets(left, right, key, columns=compare_cols,
                            options=EngineOptions(bucket_rows=_BUCKET_ROWS,
                                                  verify_key_unique=not allow_duplicates))
    except EngineError as e:
        return all_rows(f"the bucket engine cannot compare this by the rules ({e}); "
                        "the SQL engine compared every row", "sql")
    for label in ("left", "right"):
        if scan.null_keys[label]:
            raise DiffError(
                f"{label} has {scan.null_keys[label]} row(s) with NULL in key columns {key}; "
                "a NULL key cannot identify a row. Filter or fill them first."
            )
        if scan.duplicate_keys[label]:
            raise DiffError(f"{label} has duplicate keys. Use --allow-duplicates to bypass.")
    stats = scan.report()
    if len(scan.differing) > _BUCKET_ALL_RATIO * max(1, scan.nonempty):
        # Most buckets differ: every row is compared (filtering would only add work).
        return {**all_rows(None, "bucket"), **stats, "rows_compared": "all rows"}
    # A plain table: the cursors DiffResult streams through do not see TEMP objects.
    con.execute("CREATE OR REPLACE TABLE __lsr_buckets (b BIGINT)")
    if scan.differing:
        con.executemany("INSERT INTO __lsr_buckets VALUES (?)", [[b] for b in scan.differing])
    for view, src, expr in (("l_all", "l_src", scan.left_bucket_sql),
                            ("r_all", "r_src", scan.right_bucket_sql)):
        con.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM {src} "
                    f"WHERE ({expr}) IN (SELECT b FROM __lsr_buckets)")
    return {"requested": "bucket", "used": "bucket", "reason": None, **stats,
            "rows_compared": "differing buckets"}


def _is_database(source: Any) -> bool:
    """A source that compares inside a database (``lakesift.sources.database``)."""
    return bool(getattr(source, "is_database", False))


def _begin_db_passes(left: Any, right: Any, sides: list) -> bool:
    """Begin a read-only snapshot pass on every side in ``sides`` (left, right), in order;
    two database sides on the same server share one snapshot. Returns whether they do.
    The caller ends the passes (``end_pass`` is a no-op on a side that has none)."""
    lside, rside = sides
    shared = _is_database(left) and _is_database(right) and left.same_server(right)
    if shared:
        # The left pass locks both tables before its snapshot, which the right pass then
        # imports: neither table can be truncated or rewritten in between.
        lside.begin_pass(also_lock=[rside.source_sql()])
        rside.begin_pass(snapshot_id=lside.export_snapshot())
    else:
        lside.begin_pass()
        rside.begin_pass()
    for src in (left, right):
        if _is_database(src):
            src.verify_columns()  # the plan was made from the catalog before the pass
    return shared


def _db_info(sources: dict, shared: bool, rows: dict, passes: dict) -> dict:
    out: dict[str, Any] = {}
    for label, src in sources.items():
        if _is_database(src):
            out[label] = {"source": src.label, "rows_read": rows.get(label, 0),
                          "snapshot": passes.get(label)}
    if shared:
        out["shared_snapshot"] = True
    return out


def _read_databases(con, left, right, columns: dict) -> tuple[dict, Any, Any]:
    """``--engine sql`` with a database side: every row of ``columns`` (per side; None: all),
    each side in one read-only snapshot (shared when both sides are on the same server)."""
    sources = {"left": left, "right": right}
    db = {k: s for k, s in sources.items() if _is_database(s)}
    sides = [s.side() if _is_database(s) else _NoPass() for s in (left, right)]
    rows, passes, rels = {}, {}, {}
    try:
        shared = _begin_db_passes(left, right, sides)
        for label, src in db.items():
            side = sides[0 if label == "left" else 1]
            passes[label] = side.pass_info()
            table = f"__lsr_{label}_db"
            total = src.count_rows()
            rows[label] = src.fetch(con, table, columns[label])
            src.check_rows(rows[label], total)
            src.confirm()
            rels[label] = con.table(table)
    finally:
        for side in sides:
            side.end_pass()
    info = {"requested": "sql", "used": "sql", "reason": None,
            "database": _db_info(sources, shared, rows, passes)}
    return info, rels.get("left"), rels.get("right")


class _NoPass:
    """Stands in for a file side where only database sides take passes."""

    def begin_pass(self, snapshot_id: str | None = None, also_lock=()) -> None:
        pass

    def end_pass(self) -> None:
        pass


def _bucket_databases(con, left, right, lrel, rrel, key: list[str], compare_cols: list[str],
                      proj, allow_duplicates: bool, group: dict[str, str] | None = None,
                      grouped: dict[str, dict] | None = None) -> tuple[dict, Any, Any]:
    """The bucket engine with a database side.

    The bucket scan runs inside each database. In the same read-only snapshot, only the rows
    of the differing buckets are read into DuckDB (``l_all``/``r_all`` then hold just those
    rows), and the exact comparison follows as for any source. A file side is filtered the same
    way as in :func:`_bucket_prefilter`. When the scan cannot fingerprint a column by the rules
    every row is read instead, and the report says why. ``group`` names a column per side whose
    values are counted in that snapshot, into ``grouped``."""
    from lakesift.engine import DuckDBSide, EngineError, EngineOptions, scan_buckets

    sources = {"left": left, "right": right}
    sides = []
    for label, src, rel in (("l", left, lrel), ("r", right, rrel)):
        if _is_database(src):
            sides.append(src.side())
        else:
            rel.create_view(f"{label}_src", replace=True)
            sides.append(DuckDBSide(con, f"{label}_src"))
    rows: dict[str, int] = {}
    passes: dict[str, Any] = {}
    reason = None
    stats: dict[str, Any] = {}
    try:
        shared = _begin_db_passes(left, right, sides)
        for label, side in zip(("left", "right"), sides):
            if _is_database(sources[label]):
                passes[label] = side.pass_info()
        try:
            scan = scan_buckets(sides[0], sides[1], key, columns=compare_cols,
                                options=EngineOptions(bucket_rows=_BUCKET_ROWS,
                                                      verify_key_unique=not allow_duplicates),
                                own_passes=False)
        except EngineError as e:
            scan = None
            reason = (f"the bucket engine cannot compare this by the rules ({e}); every row was "
                      "read and compared exactly")
        which: list[int] | None = None
        if scan is not None:
            for label in ("left", "right"):
                if scan.null_keys[label]:
                    raise DiffError(
                        f"{label} has {scan.null_keys[label]} row(s) with NULL in key columns "
                        f"{key}; a NULL key cannot identify a row. Filter or fill them first.")
                if scan.duplicate_keys[label]:
                    raise DiffError(f"{label} has duplicate keys. Use --allow-duplicates to bypass.")
            stats = scan.report()
            if len(scan.differing) <= _BUCKET_ALL_RATIO * max(1, scan.nonempty):
                which = scan.differing
        rels = {}
        for label, short, src in (("left", "l", left), ("right", "r", right)):
            if which is None:
                where = None
            elif not which:
                where = "FALSE"
            else:
                bsql = scan.left_bucket_sql if label == "left" else scan.right_bucket_sql
                # bucket numbers are ints the engine computed, never user input
                where = f"({bsql}) IN ({', '.join(str(int(b)) for b in which)})"
            if _is_database(src):
                table = f"__lsr_{label}_db"
                total = src.count_rows()
                if scan is not None:
                    counts = scan.counts_left if label == "left" else scan.counts_right
                    src.check_rows(sum(counts.values()), total)  # the scan saw every row
                    total = sum(counts.get(b, 0) for b in (counts if which is None else which))
                rows[label] = src.fetch(con, table, proj, where=where)
                src.check_rows(rows[label], total)
                if group is not None and which is not None:
                    from lakesift.groups import count_database

                    grouped[label] = count_database(con, src, group[label])
                src.confirm()
                rels[label] = con.table(table)
                con.execute(f"CREATE OR REPLACE VIEW {short}_all AS SELECT * FROM {_q(table)}")
            elif where is None:
                con.execute(f"CREATE OR REPLACE VIEW {short}_all AS SELECT * FROM {short}_src")
            else:
                con.execute(f"CREATE OR REPLACE VIEW {short}_all AS SELECT * FROM {short}_src "
                            f"WHERE {where}")
    finally:
        for side in sides:
            side.end_pass()
    used = "sql" if scan is None else "bucket"
    compared = ("all rows" if which is None else "differing buckets")
    info = {"requested": "bucket", "used": used, "reason": reason, **stats,
            "rows_compared": compared, "database": _db_info(sources, shared, rows, passes)}
    return info, rels.get("left", lrel), rels.get("right", rrel)


def _fewer_threads(threads: int | None) -> int | None:
    """Half of ``threads`` (None: DuckDB's default), or None when it is one already."""
    if threads is None:
        con = connect()
        try:
            threads = int(_first_row(con, "SELECT current_setting('threads')")[0])
        finally:
            _spill.close(con)
    return threads // 2 or None


def diff(
    left: "Source",
    right: "Source",
    key: Sequence[str],
    *,
    exclude: Sequence[str] | None = None,
    columns: Sequence[str] | None = None,
    allow_duplicates: bool = False,
    tolerance: float | None = None,
    ignore_case: bool = False,
    memory_limit: str | None = DEFAULT_MEMORY_LIMIT,
    engine: str = "auto",
    explain: bool = True,
    rename: Mapping[str, str] | None = None,
    json_columns: Sequence[str] | None = None,
    deleted_flag: str | None = None,
    latest_by: Sequence[str] | str | None = None,
    changed_after: tuple[str, Any] | None = None,
    threads: int | None = None,
    group_by: str | None = None,
    allow_unverified_masking: bool = False,
) -> DiffResult:
    """Compare `left` and `right` cell by cell, keyed on `key`.

    `engine="bucket"` first runs the bucket scan of `lakesift.engine` over both sides and then
    compares exactly, as `"sql"` does, only the rows of the buckets whose checksums differ, so
    the join holds those rows instead of a whole side. The result is the same. A pair the bucket
    scan cannot fingerprint by the rules (TIME, LIST, keys of different kinds, ...) is compared
    by the SQL engine alone; `result.engine` says which engine ran and why. `"auto"` (the
    default) is `"bucket"` when a side is a database (PostgreSQL, Redshift, Databricks), so the scan
    runs inside the database and only the rows of differing buckets are read, else `"sql"`.

    `explain=False` leaves out `result.explanations` (`lakesift.explain`), which reads the
    changed cells once more when first asked for. It never changes what counts as different.

    `rename` maps names of the left side to the names on the right; every other option uses the
    right side's name. `exclude` takes patterns (`"_etl_*"`). `json_columns` hold JSON text that is
    equal when only key order and whitespace differ. `latest_by`, `deleted_flag` and
    `changed_after=(column, time)` leave rows out (`lakesift.options`). `result.left_out` counts
    what every one of these options left out or counted as equal.

    `group_by` names a compared column; `result.groups` then has the row counts of both sides per
    day (dates, timestamps) or value (integers, text) of it (`lakesift.groups`).

    `threads` is how many threads DuckDB may use (default: one per core).

    `allow_unverified_masking` is your word that no value is masked for a Redshift user who cannot
    see masking policies; without it such a user is refused. `result.not_verified` then says so. A
    policy that can be seen, and row-level security, are refused all the same.

    The returned `DiffResult` owns a live DuckDB connection. Since it streams rows/cells
    to the end, use it as `with diff(...) as result:` or call `result.close()` to close
    the connection.

    Raises:
        DiffError: comparison is impossible (missing/absent key, duplicate keys with
            allow_duplicates=False, an option that names a missing column, options that
            leave out every row, etc.).
    """
    from lakesift.options import Options

    key = list(key)
    if not key:
        # v0: no set-diff fallback. Stop with an explicit error.
        raise DiffError("a key is required (set-diff fallback is not supported yet).")

    if tolerance is not None and not (math.isfinite(tolerance) and tolerance >= 0):
        raise DiffError(f"tolerance must be a finite number >= 0, got {tolerance!r}")
    if engine not in ENGINES:
        raise DiffError(f"engine must be one of {', '.join(ENGINES)}, got {engine!r}")
    if threads is not None and threads < 1:
        raise DiffError(f"threads must be at least 1, got {threads!r}")
    opts = Options.parse(rename=rename, json_columns=json_columns, deleted_flag=deleted_flag,
                         latest_by=latest_by, changed_after=changed_after)
    databases = [s for s in (left, right) if _is_database(s)]
    maskable = [s for s in databases if s.masking_can_be_hidden]
    if allow_unverified_masking and not maskable:
        raise DiffError("--allow-unverified-masking is for a Redshift table, and neither side is one")
    for src in maskable:
        src.allow_unverified_masking = bool(allow_unverified_masking)
    if engine == "auto":
        engine = "bucket" if databases else "sql"
    try:
        while True:
            try:
                return _diff(left, right, key, exclude=exclude, columns=columns,
                             allow_duplicates=allow_duplicates, tolerance=tolerance,
                             ignore_case=ignore_case, memory_limit=memory_limit, engine=engine,
                             databases=bool(databases), explain=explain, opts=opts, threads=threads,
                             group_by=group_by)
            except duckdb.OutOfMemoryException as exc:
                # Every thread that reads a file holds buffers DuckDB cannot spill. Start over
                # with fewer, unless it is the disk that is full; a database is not read twice.
                threads = _fewer_threads(threads)
                if databases or threads is None or "max_temp_directory_size" in str(exc):
                    raise
    finally:
        # Every row a comparison needs is in DuckDB by now; nothing stays open in a database.
        for src in databases:
            src.close()


def _diff(left, right, key, *, exclude, columns, allow_duplicates, tolerance, ignore_case,
          memory_limit, engine, databases: bool, explain: bool, opts,
          threads: int | None = None, group_by: str | None = None) -> DiffResult:
    from lakesift.options import Plan, expand_exclude

    columns_filter = set(columns) if columns else None
    # Projection is only enabled when the user narrows the comparison (--columns/--exclude).
    # When enabled, only key + compared columns are pushed down to the scan, so unused
    # columns are never read. Side effect: added/removed rows then show only those columns
    # (schema-change detection is still based on the full schema).
    projection_active = columns_filter is not None or bool(exclude)

    # Before anything is read: what each side's version is, to tell afterwards whether an
    # input changed during the comparison (DiffResult.check_inputs).
    stamps = {"left": _stamp(left), "right": _stamp(right)}
    for src, names in ((left, opts.names_for_left(opts.json_columns)), (right, opts.json_columns)):
        if _is_database(src):
            src.read_json_as_text(names)

    con = connect(memory_limit)  # in-memory; on success DiffResult takes ownership.
    try:
        if threads is not None:
            con.execute("SET GLOBAL threads = ?", [threads])
        if projection_active or databases:
            # Get the schema cheaply before materializing data, to decide which columns to read
            # (a database: before reading any row).
            lschema = _probe_schema(con, left)
            rschema = _probe_schema(con, right)
        else:
            lrel = left.to_relation(con)
            rrel = right.to_relation(con)
            lschema = _schema_of(lrel)
            rschema = _schema_of(rrel)
        lschema = opts.rename_schema(lschema, rschema)  # from here on, the right side's names
        exclude_set, unknown_excluded = expand_exclude(exclude, lschema, rschema, key)

        # --- key validation ---
        missing = [k for k in key if k not in lschema or k not in rschema]
        if missing:
            raise DiffError(f"key columns are not present on both sides: {missing}")
        # A key compared across type families (VARCHAR vs INTEGER) goes through DuckDB's
        # implicit cast: '01' would pair with 1, and a value that does not convert fails
        # with an error that quotes the value itself. Refuse it, naming only the types.
        retyped_keys = [
            f"{k} ({lschema[k]} vs {rschema[k]})"
            for k in key
            if rules.key_rule(lschema[k], rschema[k]) == rules.REFUSE
        ]
        if retyped_keys:
            raise DiffError(
                "key columns have incompatible types on the two sides: "
                + ", ".join(retyped_keys)
                + ". Cast them to one type before diffing."
            )

        # --- columns validation ---
        # A column requested with --columns that exists on neither side is almost always a
        # typo. Silently dropping it would compare nothing and report "identical" (exit 0) —
        # a dangerous false-negative for a CI gate. (A column present on only one side is a
        # genuine schema change and is reported below, so it is allowed here.)
        if columns_filter is not None:
            unknown = sorted(c for c in columns_filter if c not in lschema and c not in rschema)
            if unknown:
                raise DiffError(f"--columns names columns present on neither side: {unknown}")

        # --- schema delta ---
        schema_changes = _schema_changes(lschema, rschema)

        # --- compared columns: common columns - key - exclude (restricted by columns if given) ---
        common = [c for c in lschema if c in rschema]
        compare_cols = [
            c
            for c in common
            if c not in key
            and c not in exclude_set
            and (columns_filter is None or c in columns_filter)
        ]

        if group_by is not None:
            from lakesift import groups

            groups.check(group_by, key + compare_cols, {"left": lschema, "right": rschema})

        # --- materialize relations + register views ---
        plan = Plan(con, opts, key, compare_cols, lschema, rschema, allow_duplicates=allow_duplicates)
        plan.note_columns(exclude, exclude_set, unknown_excluded, columns)
        schema_changes = [c for c in schema_changes if c.column not in plan.one_sided]

        # When projection is active, scan only key + compared columns here (pushdown).
        # Otherwise we already materialized everything above.
        proj = key + compare_cols if projection_active else None  # compare_cols excludes key
        if projection_active or databases:
            lrel = None if _is_database(left) else left.to_relation(con, columns=plan.columns("left", proj))
            rrel = None if _is_database(right) else right.to_relation(con, columns=plan.columns("right", proj))
        for src, side in ((left, "left"), (right, "right")):
            if _is_database(src):
                # A compared column must be read exactly; refuse before reading any row.
                src.refuse_inexact(plan.columns(side, key + compare_cols))
        engine_info: dict[str, Any] = {"requested": engine, "used": "sql", "reason": None}
        grouped: dict[str, dict] = {}
        every_row = plan.why_every_row({"left": _is_database(left), "right": _is_database(right)})
        if engine == "bucket" and every_row:
            engine = "sql"
        if not databases or engine == "bucket":
            lrel, rrel = plan.apply(lrel, rrel, proj)  # a database side is None and stays so
        if databases and engine == "bucket":
            engine_info, lrel, rrel = _bucket_databases(
                con, left, right, lrel, rrel, key, compare_cols, proj, allow_duplicates,
                group=None if group_by is None else {
                    "left": opts.names_for_left([group_by])[0], "right": group_by},
                grouped=grouped)
        elif databases:
            requested = engine_info["requested"]
            engine_info, dl, dr = _read_databases(
                con, left, right, {s: plan.columns(s, proj) for s in ("left", "right")})
            engine_info.update(requested=requested, reason=every_row if requested == "bucket" else None)
            lrel, rrel = plan.apply(dl if lrel is None else lrel, dr if rrel is None else rrel, proj)
            lrel.create_view("l_all", replace=True)
            rrel.create_view("r_all", replace=True)
        elif engine == "bucket":
            lrel.create_view("l_src", replace=True)
            rrel.create_view("r_src", replace=True)
            engine_info = _bucket_prefilter(con, key, compare_cols, allow_duplicates)
        else:
            lrel.create_view("l_all", replace=True)
            rrel.create_view("r_all", replace=True)

        # How each side's rows were read, for a source that has more than one way.
        reads = {side: info for side, src in (("left", left), ("right", right))
                 if (info := getattr(src, "read_info", None))}
        if reads:
            engine_info["read"] = reads

        def rows_left() -> tuple[int, int]:
            scanned = engine_info.get("rows")
            if scanned:
                return scanned["left"], scanned["right"]
            return tuple(_first_row(con, f"SELECT count(*) FROM {v}")[0] for v in ("l_all", "r_all"))

        plan.refuse_empty(rows_left)

        # --- NULL key ---
        # A NULL key has no identity: pairing it with the other side's NULL-key row would
        # compare two unrelated rows. Refuse instead of guessing (always, duplicates or not).
        for view, label in (("l_all", "left"), ("r_all", "right")):
            n_null = _null_key_count(con, view, key)
            if n_null:
                raise DiffError(
                    f"{label} has {n_null} row(s) with NULL in key columns {key}; "
                    "a NULL key cannot identify a row. Filter or fill them first."
                )

        # --- duplicate key ---
        if allow_duplicates:
            # Repeated keys go to a multiset comparison; unique keys stay cell-level.
            _split_duplicate_keys(con, key, key + compare_cols, lschema, rschema)
        else:
            for view, label in (("l_all", "left"), ("r_all", "right")):
                if _has_duplicate_keys(con, view, key):
                    raise DiffError(
                        f"{label} has duplicate keys. Use --allow-duplicates to bypass."
                    )
            con.execute("CREATE OR REPLACE VIEW l AS SELECT * FROM l_all")
            con.execute("CREATE OR REPLACE VIEW r AS SELECT * FROM r_all")

        key_join = " AND ".join(
            _same(f"l.{_q(k)}", f"r.{_q(k)}", lschema[k], rschema[k]) for k in key
        )

        json_equal = plan.even_json("r", "l", key_join)

        # Build the per-column diff predicate once, shared by counting/streaming (reflects tolerance/ignore_case).
        preds = {
            c: _diff_pred(
                c, lschema[c], tolerance=tolerance, ignore_case=ignore_case, rtype=rschema[c]
            )
            for c in compare_cols
        }

        # --- counts (aggregates first) — actual rows/cells are streamed on access ---
        n_removed = _first_row(con, _anti_join("count(*)", "l", "r", key_join))[0]
        n_added = _first_row(con, _anti_join("count(*)", "r", "l", key_join))[0]

        # How many cells differ that an option counts as equal: the same count without it.
        evens = {}
        if tolerance is not None:
            evens["tolerance"] = [
                c for c in compare_cols if rules.tolerance_applies(lschema[c], rschema[c])]
        if ignore_case:  # _diff_pred folds the case of any pair it compares as text
            evens["ignore-case"] = [
                c for c in compare_cols if rules.ignore_case_applies(lschema[c], rschema[c])
                or rules.family(lschema[c]) != rules.family(rschema[c])]
        exact = {
            c: _diff_pred(c, lschema[c], tolerance=None, ignore_case=False, rtype=rschema[c])
            for cols in evens.values() for c in cols
        }
        changed_rows, n_changed_cells, changed_by_column, evened = _change_stats(
            con, key_join, compare_cols, preds, exact
        )
        if opts.json_columns:
            plan.note_equal("json-columns", json_equal)
        for option, cols in evens.items():
            plan.note_equal(option, [(c, evened.get(c, 0)) for c in cols])
        late_keys = plan.late_keys(preds, key_join)

        lcols, rcols = list(lrel.columns), list(rrel.columns)
        removed_rows = _stream_dicts(
            con,
            _anti_join(_out_cols("l", lcols, lschema), "l", "r", key_join),
            _text_cols(lcols, lschema),
        )
        added_rows = _stream_dicts(
            con,
            _anti_join(_out_cols("r", rcols, rschema), "r", "l", key_join),
            _text_cols(rcols, rschema),
        )
        if allow_duplicates:
            proj = key + compare_cols
            n_removed += _first_row(con, _surplus_sql("lm", "rm", proj, "count", lschema, rschema))[0]
            n_added += _first_row(con, _surplus_sql("rm", "lm", proj, "count", rschema, lschema))[0]
            removed_rows = _chain(
                removed_rows,
                _stream_dicts(
                    con,
                    _surplus_sql("lm", "rm", proj, "rows", lschema, rschema),
                    _text_cols(proj, lschema),
                ),
            )
            added_rows = _chain(
                added_rows,
                _stream_dicts(
                    con,
                    _surplus_sql("rm", "lm", proj, "rows", rschema, lschema),
                    _text_cols(proj, rschema),
                ),
            )

        from lakesift.explain import Explanations, Sides

        def whole(view: str, src) -> str | None:
            """The view with every row of a side; None when a database kept some of them."""
            if not _is_database(src):
                return f"{view}_src" if engine == "bucket" else f"{view}_all"
            return None if engine_info.get("rows_compared") == "differing buckets" else f"{view}_all"

        def group_counts() -> dict[str, Any] | None:
            if group_by is None:
                return None
            for side, view, src, schema in (("left", "l", left, lschema), ("right", "r", right, rschema)):
                if side not in grouped:
                    grouped[side] = groups.count_view(con, whole(view, src), group_by, schema[group_by])
            if tuple(sum(grouped[s].values()) for s in ("left", "right")) != tuple(rows_left()):
                raise DiffError(f"group-by: the rows per {group_by!r} do not add up to the rows compared")
            return groups.summarize(group_by, grouped["left"], grouped["right"], all(
                groups.kind(t[group_by]) == "day" for t in (lschema, rschema)))

        explainer = _explainer(
            con, key=key, key_join=key_join, preds=preds, ltypes=lschema, rtypes=rschema,
            changed_by_column=changed_by_column,
            unmatched={"left": int(n_removed), "right": int(n_added)},
            sides=Sides(whole("l", left), whole("r", right),
                        "right" if _is_database(left) and not _is_database(right) else "left"),
        ) if explain else lambda: Explanations(status="off")

        return DiffResult(
            key=key,
            schema_changes=schema_changes,
            added=added_rows,
            removed=removed_rows,
            changed_cells=_stream_cells(
                con, key, compare_cols, key_join, preds, lschema, rschema
            ),
            changed_rows=changed_rows,
            changed_by_column=changed_by_column,
            counts={
                "added": int(n_added),
                "removed": int(n_removed),
                "changed_cells": n_changed_cells,
            },
            resource=con,
            engine=engine_info,
            input_check=lambda: _check_inputs(stamps, {"left": left, "right": right}),
            explain=explainer,
            left_out=plan.items,
            not_verified=[{"side": side, **item} for side, src in (("left", left), ("right", right))
                          if _is_database(src) for item in src.not_verified()],
            changed_after=late_keys,
            row_counts=rows_left,
            groups=group_counts,
        )
    except BaseException:
        # Failure before returning the result -> we close the connection (on success DiffResult owns it).
        _spill.close(con)
        raise
