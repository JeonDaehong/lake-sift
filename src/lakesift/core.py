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
import os
import tempfile
from typing import TYPE_CHECKING, Any, Iterator, Sequence

import duckdb

from lakesift._sql import quote_identifier as _q
from lakesift.result import CellChange, DiffResult, SchemaChange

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

    ``memory_limit`` (e.g. ``"2GB"``) caps DuckDB's memory; work beyond it spills to the system
    temp directory. ``None`` keeps DuckDB's default (80% of RAM).
    """
    con = duckdb.connect()
    # GLOBAL so the cursors DiffResult opens for streaming inherit it too.
    con.execute("SET GLOBAL TimeZone = 'UTC'")
    if memory_limit is not None:
        try:
            con.execute("SET GLOBAL memory_limit = ?", [str(memory_limit)])
        except duckdb.Error as exc:
            con.close()
            raise DiffError(f"invalid memory limit {memory_limit!r}: {exc}") from None
        spill = os.path.join(tempfile.gettempdir(), "lake-sift-spill")
        con.execute("SET GLOBAL temp_directory = ?", [spill])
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
    table (Iceberg/Delta: metadata only, no full scan). Otherwise read from the
    `to_relation` relation (Parquet is lazy, so only the footer is read — cheap). Either
    way the type strings are unified to DuckDB's representation, so left/right comparison
    stays consistent.
    """
    arrow_schema = getattr(source, "arrow_schema", None)
    if arrow_schema is not None:
        return _schema_of_arrow(con, arrow_schema())
    return _schema_of(source.to_relation(con))


def _has_duplicate_keys(con, view: str, key: Sequence[str]) -> bool:
    cols = ", ".join(_q(k) for k in key)
    sql = f"SELECT 1 FROM {view} GROUP BY {cols} HAVING count(*) > 1 LIMIT 1"
    return con.execute(sql).fetchone() is not None


def _null_key_count(con, view: str, key: Sequence[str]) -> int:
    """Rows whose key has a NULL in any key column."""
    cond = " OR ".join(f"{_q(k)} IS NULL" for k in key)
    return int(con.execute(f"SELECT count(*) FROM {view} WHERE {cond}").fetchone()[0])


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


# Classify DuckDB type strings (ignoring case/parameters).
_NUMERIC_HINTS = ("INT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL", "HUGEINT")
_TEXT_HINTS = ("VARCHAR", "CHAR", "TEXT", "STRING")


def _type_matches(t: str, hints: tuple[str, ...]) -> bool:
    u = t.upper()
    return any(h in u for h in hints)


def _is_numeric(t: str) -> bool:
    return _type_matches(t, _NUMERIC_HINTS)


def _is_text(t: str) -> bool:
    return _type_matches(t, _TEXT_HINTS)


_TEMPORAL_HINTS = ("TIMESTAMP", "DATE", "TIME")


def _family(t: str) -> str:
    """Coarse comparison family of a DuckDB type string."""
    u = t.upper()
    if "[]" in u or u.startswith(("STRUCT", "MAP", "UNION")):
        return "nested"
    if "INTERVAL" in u:  # before the numeric check: "INTERVAL" contains "INT"
        return "INTERVAL"
    if _type_matches(u, _TEMPORAL_HINTS):
        return "temporal"
    if _is_numeric(u):
        return "numeric"
    if _is_text(u):
        return "text"
    return u  # anything else is only comparable to its own type


def _diff_pred(
    col: str,
    ltype: str,
    *,
    tolerance: float | None,
    ignore_case: bool,
    rtype: str | None = None,
) -> str:
    """SQL boolean expression that is TRUE when a cell is considered 'different'.

    The default is `IS DISTINCT FROM` (NULL==NULL equal). Options:
    - tolerance: numeric columns are equal when `abs(l-r) <= tol`.
    - ignore_case: text columns are compared case-insensitively.
    Only one applies, based on the column type (left side).

    When the two sides have different types from different families (e.g. VARCHAR vs
    INTEGER), the values are compared as text. Leaving it to DuckDB's implicit cast would
    coerce '01' to 1 and silently call the cell unchanged. Types of one family (INTEGER vs
    BIGINT, DECIMAL vs DOUBLE, DATE vs TIMESTAMP) keep the engine's typed comparison.
    """
    lc, rc = f"l.{_q(col)}", f"r.{_q(col)}"
    if rtype is not None and rtype != ltype and _family(ltype) != _family(rtype):
        lv, rv = f"CAST({lc} AS VARCHAR)", f"CAST({rc} AS VARCHAR)"
        if ignore_case:
            lv, rv = f"lower({lv})", f"lower({rv})"
        return f"{lv} IS DISTINCT FROM {rv}"
    if tolerance is not None and _is_numeric(ltype) and (rtype is None or _is_numeric(rtype)):
        tol = repr(float(tolerance))  # a float, so inlining is injection-safe
        # different = NOT (identical — NULL==NULL, NaN==NaN, inf==inf — or both finite and
        # within tol). The finiteness guard matters: arithmetic on NaN/inf yields NaN, and
        # a NaN must never be "within tolerance" of a number.
        fin = lambda c: f"isfinite(CAST({c} AS DOUBLE))"  # noqa: E731
        return (
            f"NOT ( {lc} IS NOT DISTINCT FROM {rc} OR "
            f"({fin(lc)} AND {fin(rc)} AND abs({lc} - {rc}) <= {tol}) )"
        )
    if ignore_case and _is_text(ltype):
        return f"lower({lc}) IS DISTINCT FROM lower({rc})"
    return f"{lc} IS DISTINCT FROM {rc}"


def _fetch_batched(cur) -> Iterator[tuple]:
    """Yield rows from an executed cursor in `_BATCH`-sized fetches (bounded memory)."""
    while True:
        rows = cur.fetchmany(_BATCH)
        if not rows:
            break
        yield from rows


def _stream_dicts(con, sql: str):
    """Generator factory yielding each result row as a dict (fresh cursor per access)."""

    def factory() -> Iterator[dict[str, Any]]:
        cur = con.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        for row in _fetch_batched(cur):
            yield dict(zip(cols, row))

    return factory


def _stream_cells(con, key: list[str], compare_cols: list[str], key_join: str, preds: dict[str, str]):
    """Generator factory streaming changed cells, one cursor per column in turn.

    Each column may have different old/new types; merging into one query would coerce
    them to a common type and distort values. So we stream per-column queries in sequence
    to preserve the original types.
    """
    key_sel = ", ".join(f"l.{_q(k)} AS {_q(k)}" for k in key)

    def factory() -> Iterator[CellChange]:
        for c in compare_cols:
            qc = _q(c)
            sql = (
                f"SELECT {key_sel}, l.{qc} AS old_val, r.{qc} AS new_val "
                f"FROM l JOIN r ON {key_join} "
                f"WHERE {preds[c]}"
            )
            cur = con.cursor()
            cur.execute(sql)
            for row in _fetch_batched(cur):
                keyvals = {k: row[i] for i, k in enumerate(key)}
                yield CellChange(key=keyvals, column=c, old=row[-2], new=row[-1])

    return factory


def _chain(*factories):
    """Generator factory yielding every row of each factory in turn."""

    def factory() -> Iterator[Any]:
        for f in factories:
            yield from f()

    return factory


# Internal column name for multiset counts; prefixed so it cannot collide with user columns.
_N = "__lakesift_n"


def _split_duplicate_keys(con, key: Sequence[str], proj: Sequence[str]) -> None:
    """With duplicates allowed, route keys that repeat on either side to a multiset path.

    Registers `l`/`r` (rows whose key is unique on *both* sides — compared cell by cell as
    usual) and `lm`/`rm` (`proj` + multiplicity for rows of the repeated keys). A repeated
    key has no well-defined cell pairing, so those rows are compared as multisets: a row
    surplus on one side is a removal/addition, however the rows are ordered.
    """
    kcols = ", ".join(_q(k) for k in key)
    on = " AND ".join(f"a.{_q(k)} IS NOT DISTINCT FROM d.{_q(k)}" for k in key)
    pcols = ", ".join(_q(c) for c in proj)
    con.execute(
        f"CREATE OR REPLACE VIEW dupk AS "
        f"SELECT {kcols} FROM l_all GROUP BY {kcols} HAVING count(*) > 1 "
        f"UNION SELECT {kcols} FROM r_all GROUP BY {kcols} HAVING count(*) > 1"
    )
    for side in ("l", "r"):
        con.execute(
            f"CREATE OR REPLACE VIEW {side} AS "
            f"SELECT a.* FROM {side}_all a ANTI JOIN dupk d ON {on}"
        )
        con.execute(
            f"CREATE OR REPLACE VIEW {side}m AS "
            f"SELECT {', '.join('a.' + _q(c) for c in proj)}, count(*) AS {_N} "
            f"FROM {side}_all a SEMI JOIN dupk d ON {on} GROUP BY {pcols}"
        )


def _surplus_sql(outer: str, inner: str, proj: Sequence[str], select: str) -> str:
    """Rows of multiset `outer` in excess of `inner`, repeated by the excess count.

    `select` is `count`-mode (`"count"` -> total surplus) or row mode (anything else)."""
    on = " AND ".join(f"o.{_q(c)} IS NOT DISTINCT FROM i.{_q(c)}" for c in proj)
    ocols = ", ".join(f"o.{_q(c)}" for c in proj)
    excess = (
        f"SELECT {ocols}, o.{_N} - coalesce(i.{_N}, 0) AS __d "
        f"FROM {outer} o LEFT JOIN {inner} i ON {on}"
    )
    if select == "count":
        return f"SELECT coalesce(sum(__d), 0) FROM ({excess}) WHERE __d > 0"
    cols = ", ".join(_q(c) for c in proj)
    return (
        f"SELECT {cols} FROM (SELECT *, unnest(range(__d)) AS __i "
        f"FROM ({excess}) WHERE __d > 0)"
    )


def _change_stats(
    con, key_join: str, compare_cols: list[str], preds: dict[str, str]
) -> tuple[int, int, list[tuple[str, int]]]:
    """Compute (changed_rows, changed_cells, changed_by_column) over keys present on both sides.

    A single aggregate scan yields the changed-row count plus each column's changed-cell
    count; the per-column counts are summed for the total and sorted (desc, dropping zeros)
    for `changed_by_column`. Returns zeros when there are no comparable columns.
    """
    if not compare_cols:
        return 0, 0, []
    any_diff = " OR ".join(f"({preds[c]})" for c in compare_cols)
    # Pull each column's changed-cell count in the same scan (sum totals in Python).
    per_col = ", ".join(
        f"COALESCE(sum(({preds[c]})::INT), 0) AS col{i}" for i, c in enumerate(compare_cols)
    )
    row = con.execute(
        f"SELECT count(*) FILTER (WHERE {any_diff}) AS cr, {per_col} "
        f"FROM l JOIN r ON {key_join}"
    ).fetchone()
    per_counts = [int(x) for x in row[1:]]
    changed_by_column = sorted(
        ((c, n) for c, n in zip(compare_cols, per_counts) if n > 0),
        key=lambda t: t[1],
        reverse=True,
    )
    return int(row[0]), sum(per_counts), changed_by_column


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
        con.close()
    return DiffResult(
        key=[], schema_changes=_schema_changes(lschema, rschema, compare_types=compare_types)
    )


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
) -> DiffResult:
    """Compare `left` and `right` cell by cell, keyed on `key`.

    The returned `DiffResult` owns a live DuckDB connection. Since it streams rows/cells
    to the end, use it as `with diff(...) as result:` or call `result.close()` to close
    the connection.

    Raises:
        DiffError: comparison is impossible (missing/absent key, duplicate keys with
            allow_duplicates=False, etc.).
    """
    key = list(key)
    if not key:
        # v0: no set-diff fallback. Stop with an explicit error.
        raise DiffError("a key is required (set-diff fallback is not supported yet).")

    if tolerance is not None and not (math.isfinite(tolerance) and tolerance >= 0):
        raise DiffError(f"tolerance must be a finite number >= 0, got {tolerance!r}")

    exclude_set = set(exclude or [])
    columns_filter = set(columns) if columns else None
    # Projection is only enabled when the user narrows the comparison (--columns/--exclude).
    # When enabled, only key + compared columns are pushed down to the scan, so unused
    # columns are never read. Side effect: added/removed rows then show only those columns
    # (schema-change detection is still based on the full schema).
    projection_active = columns_filter is not None or bool(exclude_set)

    con = connect(memory_limit)  # in-memory; on success DiffResult takes ownership.
    try:
        if projection_active:
            # Get the schema cheaply before materializing data, to decide which columns to read.
            lschema = _probe_schema(con, left)
            rschema = _probe_schema(con, right)
        else:
            lrel = left.to_relation(con)
            rrel = right.to_relation(con)
            lschema = _schema_of(lrel)
            rschema = _schema_of(rrel)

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
            if _family(lschema[k]) != _family(rschema[k])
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

        # --- materialize relations + register views ---
        # When projection is active, scan only key + compared columns here (pushdown).
        # Otherwise we already materialized everything above.
        if projection_active:
            proj = key + compare_cols  # compare_cols excludes key, so no duplicates
            lrel = left.to_relation(con, columns=proj)
            rrel = right.to_relation(con, columns=proj)
        lrel.create_view("l_all", replace=True)
        rrel.create_view("r_all", replace=True)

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
            _split_duplicate_keys(con, key, key + compare_cols)
        else:
            for view, label in (("l_all", "left"), ("r_all", "right")):
                if _has_duplicate_keys(con, view, key):
                    raise DiffError(
                        f"{label} has duplicate keys. Use --allow-duplicates to bypass."
                    )
            con.execute("CREATE OR REPLACE VIEW l AS SELECT * FROM l_all")
            con.execute("CREATE OR REPLACE VIEW r AS SELECT * FROM r_all")

        key_join = " AND ".join(f"l.{_q(k)} IS NOT DISTINCT FROM r.{_q(k)}" for k in key)

        # Build the per-column diff predicate once, shared by counting/streaming (reflects tolerance/ignore_case).
        preds = {
            c: _diff_pred(
                c, lschema[c], tolerance=tolerance, ignore_case=ignore_case, rtype=rschema[c]
            )
            for c in compare_cols
        }

        # --- counts (aggregates first) — actual rows/cells are streamed on access ---
        n_removed = con.execute(_anti_join("count(*)", "l", "r", key_join)).fetchone()[0]
        n_added = con.execute(_anti_join("count(*)", "r", "l", key_join)).fetchone()[0]

        changed_rows, n_changed_cells, changed_by_column = _change_stats(
            con, key_join, compare_cols, preds
        )

        removed_rows = _stream_dicts(con, _anti_join("l.*", "l", "r", key_join))
        added_rows = _stream_dicts(con, _anti_join("r.*", "r", "l", key_join))
        if allow_duplicates:
            proj = key + compare_cols
            n_removed += con.execute(_surplus_sql("lm", "rm", proj, "count")).fetchone()[0]
            n_added += con.execute(_surplus_sql("rm", "lm", proj, "count")).fetchone()[0]
            removed_rows = _chain(
                removed_rows, _stream_dicts(con, _surplus_sql("lm", "rm", proj, "rows"))
            )
            added_rows = _chain(
                added_rows, _stream_dicts(con, _surplus_sql("rm", "lm", proj, "rows"))
            )

        return DiffResult(
            key=key,
            schema_changes=schema_changes,
            added=added_rows,
            removed=removed_rows,
            changed_cells=_stream_cells(con, key, compare_cols, key_join, preds),
            changed_rows=changed_rows,
            changed_by_column=changed_by_column,
            counts={
                "added": int(n_added),
                "removed": int(n_removed),
                "changed_cells": n_changed_cells,
            },
            resource=con,
        )
    except BaseException:
        # Failure before returning the result -> we close the connection (on success DiffResult owns it).
        con.close()
        raise
