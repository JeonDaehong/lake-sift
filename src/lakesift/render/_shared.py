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

"""Helpers shared by the human and Markdown renderers."""

from __future__ import annotations

import datetime as _dt
import decimal as _decimal
import uuid as _uuid
from typing import TYPE_CHECKING, Any, Iterable, Iterator, Sequence, Tuple

from lakesift.redact import key_only, mask_value
from lakesift.result import ExactText, SchemaChange

if TYPE_CHECKING:
    from lakesift.preview import PreviewResult
    from lakesift.result import CellChange

# With no --sample, cap the sample rows so a huge diff doesn't flood the console
# or bloat a PR comment. Shared so both renderers default identically.
DEFAULT_MAX_ROWS = 20

# Partitions are listed inline; past this many, show a count instead of a wall of values.
_MAX_PARTITIONS_SHOWN = 5


def fmt_bytes(n: int) -> str:
    """Byte count as a short human-readable size (1708 -> '1.7 KB')."""
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"  # pragma: no cover - unreachable, the loop exits at TB


def fmt_partitions(partitions: Sequence[dict], show_values: bool = False) -> str:
    """Partition values as `col=value` groups (`dt=2026-07-15, dt=2026-07-14`).

    Partition values are column values, so with values hidden only the partition columns
    are named (`by dt`)."""
    if not show_values:
        cols: list[str] = []
        for p in partitions:
            cols += [c for c in p if c not in cols]
        return f"by {', '.join(cols)}" if cols else ""
    shown = [fmt_pairs(p) for p in partitions[:_MAX_PARTITIONS_SHOWN]]
    rest = len(partitions) - len(shown)
    return ", ".join(shown) + (f", … +{rest} more" if rest > 0 else "")


def preview_facts(p: "PreviewResult", show_values: bool = False) -> list[Tuple[str, str, str]]:
    """The preview's cost table as (label, value, note) rows, shared by both renderers.

    Only the layout differs between human and Markdown output, so the wording — and the
    arithmetic behind it — lives here once.
    """
    facts = [
        (
            "files",
            f"{p.files_differing} of {p.files_left + p.files_right} differ",
            f"{p.files_shared} shared → provably identical",
        ),
        (
            "rows to scan",
            f"{p.rows_to_scan:,} of {p.rows_total:,}",
            f"{p.scan_fraction:.1%} of a full diff",
        ),
        ("bytes to scan", f"{fmt_bytes(p.bytes_to_scan)} of {fmt_bytes(p.bytes_total)}", ""),
    ]
    if p.partitions_touched:
        facts.append(
            (
                "partitions",
                f"{len(p.partitions_touched)} touched",
                fmt_partitions(p.partitions_touched, show_values),
            )
        )
    return facts


def fmt_rows(n: int) -> str:
    return f"{n:,} row" if n == 1 else f"{n:,} rows"


NULL_KEY_NOTE = (
    "no key-range proof: the key columns may hold NULL, and a diff refuses NULL keys"
)


def preview_bounds(p: "PreviewResult") -> list[Tuple[str, str, str]]:
    """The key-range proofs as (label, value, note) rows. Empty when no key was given."""
    if not p.key_pruned:
        return []
    note = "pure append/delete: no existing row is touched" if p.is_pure_append() else ""
    return [
        ("provably added", fmt_rows(p.provably_added), ""),
        ("provably removed", fmt_rows(p.provably_removed), ""),
        ("may have changed", f"at most {fmt_rows(p.max_changed_rows)}", note),
    ]


def fmt_value(v: Any) -> str:
    """One value for people: strings stay quoted (so `'1'` and `1` differ), but dates, times,
    decimals and UUIDs print as their plain text, not as `datetime.datetime(2024, 1, 1, 0, 0)`."""
    if isinstance(v, ExactText):
        return str(v)
    if isinstance(v, _dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (_dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, (_decimal.Decimal, _uuid.UUID, _dt.timedelta)):
        return str(v)
    return repr(v)


def fmt_pairs(d: dict) -> str:
    """Render a dict (a row, or a row's key) as `col=value` pairs."""
    return ", ".join(f"{k}={fmt_value(v)}" for k, v in d.items())


def fmt_row(row: dict, key: Sequence[str], show_values: bool = False) -> str:
    """An added/removed row as `col=value` pairs — only its key columns unless
    `show_values`."""
    return fmt_pairs(row if show_values else key_only(row, key))


def fmt_cell_change(c: "CellChange", show_values: bool = False) -> str:
    """A changed cell as `[key] column: old → new` — the value delta both renderers show.

    Only the leading symbol/style differs between human and Markdown output, so the body
    wording lives here once (mirroring how `schema_detail` centralizes schema changes).
    With values hidden, old/new print as `***` (a NULL stays `None`).
    """
    old, new = (c.old, c.new) if show_values else (mask_value(c.old), mask_value(c.new))
    note = f"  ({c.note})" if getattr(c, "note", None) else ""
    return f"[{fmt_pairs(c.key)}] {c.column}: {fmt_value(old)} → {fmt_value(new)}{note}"


_LATE = {"changed": "changed", "only_left": "only on the left", "only_right": "only on the right"}


def fmt_late(k: dict) -> str:
    """A key set aside by `--changed-after` whose rows differ (`DiffResult.changed_after`)."""
    return f"[{fmt_pairs(k['key'])}] {_LATE[k['status']]}, set aside"


def schema_detail(c: SchemaChange) -> str:
    """Type trailer for a schema change, including its leading separator.

    ` (type)` for an added/removed column, `: old → new` for a type change. Both
    renderers append this after the (differently-styled) symbol + column name, so the
    per-kind dispatch lives here rather than being duplicated in each renderer.
    """
    if c.kind == "added":
        return f" ({c.new_type})"
    if c.kind == "removed":
        return f" ({c.old_type})"
    return f": {c.old_type} → {c.new_type}"


def top_split(
    changed_by_column: Sequence[Tuple[str, int]], k: int
) -> Tuple[Sequence[Tuple[str, int]], int]:
    """Split the changed-by-column list for the 'top changed columns' line.

    Returns `(top_k, remaining)` — the first `k` (col, count) pairs and how many were
    left out. Centralizes the slice + overflow count both renderers need.
    """
    top = changed_by_column[:k]
    return top, len(changed_by_column) - len(top)


def sampled(items: Iterable[Any], total: int, max_rows: int) -> Iterator[Tuple[str, Any]]:
    """Stream a change list capped at `max_rows`, tagging each yield for the caller.

    Yields `("row", item)` for up to `max_rows` items, then `("more", overflow)` once if
    the source has more, where `overflow = total - max_rows`. This keeps the truncation
    and overflow-count logic in one place; each renderer only decides how to format a row
    line versus the "… +N more" marker. `items` may be a streaming iterator, so it is
    never materialized.
    """
    shown = 0
    for it in items:
        if shown >= max_rows:
            yield "more", total - max_rows
            return
        yield "row", it
        shown += 1
