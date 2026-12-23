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

"""Pure view models for the dashboard pages, built only from what the run store holds.

Kept apart from the routes so they can be tested without a server:

* `target_of` names *what* a run compared, ignoring the pinned version, so the nightly
  runs of `legacy/orders.parquet` vs `delta:lake/orders@3`, `@4`, `@5` line up as one row.
* `grid_model` lays runs out as an Airflow-style grid: one row per target, one column per
  time bucket (day, hour or minute, whichever first gives more than one column).
* `examples_by_key` regroups the stored changed cells by row key, so a page can show a
  row's old and new values side by side.
"""

from __future__ import annotations

import re
from collections import OrderedDict
from datetime import datetime
from typing import Any, Iterable, Optional

# `@<snapshot|ref|version>` with an optional `^` (parent), at the end of an iceberg:/delta: operand.
_PIN = re.compile(r"@[^@/\\]*\^?$")

GRANULARITIES = ("day", "hour", "minute")
_FMT = {"day": "%Y-%m-%d", "hour": "%Y-%m-%d %H:00", "minute": "%Y-%m-%d %H:%M"}


def unpinned(spec: str) -> str:
    """`delta:lake/orders@4` -> `delta:lake/orders`; a Parquet path is returned as is."""
    if spec.startswith(("iceberg:", "delta:")):
        return _PIN.sub("", spec)
    return spec


def _csv(v: Any) -> str:
    if isinstance(v, (list, tuple)):
        return ",".join(str(x) for x in v)
    return str(v or "")


def scope_of(run: dict[str, Any]) -> str:
    """What a run checked, beyond its two operands: the kind and every option that changes
    which differences it can see. Empty for a plain full value diff with no key recorded.

    Two runs with different scopes answer different questions — a schema-only "identical"
    says nothing about the data, and a diff of one column says nothing about the others —
    so they must never share a grid row or a history strip.
    """
    params = run.get("params") or {}
    kind = run.get("kind") or params.get("mode") or "diff"
    parts: list[str] = []
    if kind == "schema":
        parts.append("schema only, presence" if params.get("structural_only") else "schema only")
    elif kind == "preview":
        parts.append("preview")
    elif kind != "diff":
        parts.append(str(kind))
    key = params.get("key") or run.get("key")
    if key and kind != "schema":
        parts.append(f"key {_csv(key) if isinstance(key, (list, tuple)) else key.replace(' ', '')}")
    if kind == "diff":
        if params.get("columns"):
            parts.append(f"columns {_csv(params['columns'])}")
        if params.get("exclude"):
            parts.append(f"exclude {_csv(params['exclude'])}")
        if params.get("tolerance") is not None:
            parts.append(f"tolerance {params['tolerance']}")
        if params.get("ignore_case"):
            parts.append("ignore case")
        if params.get("allow_duplicates"):
            parts.append("duplicates allowed")
    if params.get("upstreams"):
        parts.append(f"upstream {_csv(sorted(params['upstreams']))}")
        if (params.get("sql_dialect") or "duckdb") != "duckdb":
            parts.append(f"dialect {params['sql_dialect']}")
    return " · ".join(parts)


def target_of(run: dict[str, Any]) -> str:
    """A stable name for what a run compared: both operands without their pinned version,
    plus its scope (`scope_of`), so only runs that answer the same question line up."""
    pair = f"{unpinned(run['left'])} → {unpinned(run['right'])}"
    scope = scope_of(run)
    return f"{pair} [{scope}]" if scope else pair


def _bucket(ts: float, by: str) -> str:
    return datetime.fromtimestamp(ts).strftime(_FMT[by])


def pick_granularity(runs: Iterable[dict[str, Any]]) -> str:
    """The coarsest unit that still splits the runs into more than one column."""
    stamps = [r["created_at"] for r in runs]
    for by in GRANULARITIES:
        if len({_bucket(t, by) for t in stamps}) > 1:
            return by
    return "day"


def _label(bucket: str, by: str) -> tuple[str, str]:
    """(top line, bottom line) for a column header."""
    d = datetime.strptime(bucket, _FMT[by])
    if by == "day":
        return d.strftime("%b"), d.strftime("%d")
    return d.strftime("%b %d"), d.strftime("%H:%M")


def grid_model(
    runs: list[dict[str, Any]], *, by: Optional[str] = None, max_cols: int = 14
) -> dict[str, Any]:
    """Rows = targets, columns = time buckets (oldest left), cell = latest run in the bucket."""
    if by not in GRANULARITIES:
        by = pick_granularity(runs)
    buckets = sorted({_bucket(r["created_at"], by) for r in runs})[-max_cols:]
    keep = set(buckets)
    rows: "OrderedDict[str, dict[str, Any]]" = OrderedDict()
    for r in sorted(runs, key=lambda r: (r["created_at"], r["id"])):
        b = _bucket(r["created_at"], by)
        name = target_of(r)
        row = rows.setdefault(name, {"target": name, "cells": {}, "latest": None, "total": 0})
        row["total"] += 1
        row["latest"] = r
        if b in keep:
            cell = row["cells"].setdefault(b, {"run": r, "count": 0})
            cell["run"] = r  # runs are in time order, so the last one wins
            cell["count"] += 1
    out_rows = sorted(rows.values(), key=lambda x: x["target"])
    for row in out_rows:
        row["cells"] = [row["cells"].get(b) for b in buckets]
    return {
        "by": by,
        "columns": [{"bucket": b, "label": _label(b, by)} for b in buckets],
        "rows": out_rows,
    }


def history_of(runs: list[dict[str, Any]], run: dict[str, Any], limit: int = 24) -> list[dict[str, Any]]:
    """Earlier and later runs of the same target, oldest first (for a status strip)."""
    name = target_of(run)
    same = [r for r in runs if target_of(r) == name]
    same.sort(key=lambda r: (r["created_at"], r["id"]))
    return same[-limit:]


def examples_by_key(cells: Iterable[dict[str, Any]], limit: int = 8) -> list[dict[str, Any]]:
    """Group changed cells by row key: [{"key": "order_id=7", "cells": [{column, old, new}]}]."""
    groups: "OrderedDict[str, list[dict[str, Any]]]" = OrderedDict()
    for c in cells:
        key = c.get("key")
        if isinstance(key, dict):
            label = ", ".join(f"{k}={v}" for k, v in key.items())
        else:
            label = str(key)
        if label not in groups:
            if len(groups) >= limit:
                continue
            groups[label] = []
        cell = {"column": c.get("column"), "old": c.get("old"), "new": c.get("new")}
        if c.get("note"):
            cell["note"] = c["note"]
        groups[label].append(cell)
    return [{"key": k, "cells": v} for k, v in groups.items()]


def column_bars(changed_by_column: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Changed-cell counts per column, with each bar's share of the largest."""
    items = [dict(c) for c in changed_by_column]
    top = max((c["count"] for c in items), default=0) or 1
    for c in items:
        c["pct"] = round(100.0 * c["count"] / top, 1)
    return items


def _run_key(run: dict[str, Any]) -> list[str]:
    params = run.get("params") or {}
    key = params.get("key")
    if isinstance(key, list) and key:
        return [str(k) for k in key]
    return [k.strip() for k in (run.get("key") or "").split(",") if k.strip()]


def redact_run(run: dict[str, Any]) -> dict[str, Any]:
    """A copy of a stored run with its cell values hidden, for display and /json.

    Runs recorded before values were masked at store time still hold raw values; they stay
    in the database untouched and are hidden here instead. Added/removed rows keep their key
    columns, changed cells keep key and column with old/new masked (NULL kept), preview
    partitions keep their column names.
    """
    from lakesift.redact import key_only, mask_value, redact_error

    detail = run.get("detail")
    if not isinstance(detail, dict) or "values" not in detail:
        # Stored before values were masked: an error message may quote a cell value.
        if run.get("error"):
            run = {**run, "error": redact_error(str(run["error"]))}
    if not isinstance(detail, dict):
        return run
    key = _run_key(run)
    d = dict(detail)
    for name in ("added", "removed"):
        if isinstance(d.get(name), list):
            d[name] = [key_only(r, key) if isinstance(r, dict) else r for r in d[name]]
    if isinstance(d.get("changed_cells"), list):
        d["changed_cells"] = [
            {**c, "old": mask_value(c.get("old")), "new": mask_value(c.get("new"))}
            if isinstance(c, dict) else c
            for c in d["changed_cells"]
        ]
    if isinstance(d.get("partitions_touched"), list):
        d["partitions_touched"] = [
            {k: mask_value(v) for k, v in p.items()} if isinstance(p, dict) else p
            for p in d["partitions_touched"]
        ]
    d["values"] = "masked"
    return {**run, "detail": d}
