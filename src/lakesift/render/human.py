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

"""Human-readable color output (+ added / - removed / ~ changed cell)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from rich.console import Console
from rich.markup import escape

from lakesift.explain import describe
from lakesift.render._shared import (
    DEFAULT_MAX_ROWS,
    fmt_cell_change,
    fmt_late,
    fmt_row,
    NULL_KEY_NOTE,
    preview_bounds,
    preview_facts,
    sampled,
    schema_detail,
    top_split,
)
from lakesift.result import DiffResult

if TYPE_CHECKING:
    from lakesift.preview import PreviewResult

# Per-kind (color, symbol) for a schema-change line; the shared type trailer follows.
_SCHEMA_STYLE = {"added": ("green", "+"), "removed": ("red", "-"), "type_changed": ("yellow", "~")}


def _schema_lines(result, console: Console) -> None:
    """Print the schema deltas (escaped so names/types aren't read as rich markup)."""
    for c in result.schema_changes:
        color, sym = _SCHEMA_STYLE[c.kind]
        console.print(
            f"[{color}]{sym} column[/{color}] {escape(c.column)}{escape(schema_detail(c))}"
        )


def render_preview_human(
    preview: "PreviewResult", *, console: Console | None = None, show_values: bool = False
) -> None:
    """Print a metadata-only preview: what a diff would cost and what it can't be.

    Partition values are shown only with `show_values`."""
    console = console or Console()

    # Non-ASCII punctuation is avoided in console output: a Windows cp949 console cannot
    # encode an em dash and would crash. ('→' and '…' are in cp949 and are safe.)
    if preview.is_empty():
        console.print(
            "[green]= provably identical[/green] [dim](every data file is shared; no data read)[/dim]"
        )
        return

    _schema_lines(preview, console)

    def rows(facts) -> None:
        for label, value, note in facts:
            trailer = f"  [dim]{escape(note)}[/dim]" if note else ""
            console.print(f"  [dim]{label:<17}[/dim]{escape(value)}{trailer}")

    console.print("[bold]blast radius[/bold] [dim](from metadata only, no data read)[/dim]")
    rows(preview_facts(preview, show_values))

    bounds = preview_bounds(preview)
    if bounds:
        console.print("[bold]proof[/bold] [dim](from key ranges)[/dim]")
        rows(bounds)
    elif preview.key_may_be_null:
        console.print(f"  [dim]{escape(NULL_KEY_NOTE)}[/dim]")
    else:
        console.print("  [dim]pass --key for the key-range proofs[/dim]")

    if preview.has_deletes:
        console.print("  [dim]note: merge-on-read delete files present[/dim]")


def _not_verified(result: DiffResult, console: Console) -> None:
    for item in result.not_verified:
        console.print(f"  [yellow]not verified:[/yellow] {escape(item['side'])}: {escape(item['text'])}")


def _left_out(result: DiffResult, console: Console, max_rows: int, summary_only: bool) -> None:
    """What the options left out, with the keys `--changed-after` set aside that differ."""
    if not result.left_out:
        return
    console.print("  [dim]left out or counted as equal by options:[/dim]")
    for item in result.left_out:
        console.print(f"    {escape(item['text'])}")
    differing = sum(i["count"] for i in result.left_out if i["what"] == "differing_keys")
    if summary_only or not differing:
        return
    for kind, val in sampled(result.changed_after, differing, max_rows):
        if kind == "more":
            console.print(f"  [dim]... +{val} more[/dim]")
        else:
            console.print(f"[cyan]?[/cyan] {escape(fmt_late(val))}")


def render_human(
    result: DiffResult,
    *,
    console: Console | None = None,
    max_rows: int = DEFAULT_MAX_ROWS,
    top_columns: int = 5,
    summary_only: bool = False,
    show_values: bool = False,
) -> None:
    """Print a diff for people. Rows and cells show the key and column names; other values
    are masked as `***` unless `show_values`."""
    console = console or Console()

    if result.is_empty():
        if result.not_verified:
            console.print("[yellow]= no differences[/yellow] in the values this user was shown")
        elif result.left_something_out():
            console.print("[green]= no differences[/green] in what was compared")
        else:
            console.print("[green]= no differences[/green]")
        _not_verified(result, console)
        _left_out(result, console, max_rows, summary_only)
        return

    _schema_lines(result, console)

    s = result.summary()
    console.print(
        f"[green]+{s['added']}[/green] added  "
        f"[red]-{s['removed']}[/red] removed  "
        f"[yellow]~{s['changed']}[/yellow] changed rows "
        f"([yellow]{s['changed_cells']}[/yellow] cells)"
    )
    _not_verified(result, console)

    # Top-K columns by changed cells (to see at a glance where things shifted).
    if top_columns > 0 and result.changed_by_column:
        top, rest = top_split(result.changed_by_column, top_columns)
        parts = ", ".join(f"{escape(col)} ({n})" for col, n in top)
        if rest > 0:
            parts += f", [dim]… +{rest} more[/dim]"
        console.print(f"  [dim]top changed columns:[/dim] {parts}")

    found = result.explanations
    if found is not None and found.items:
        console.print("  [dim]possible explanations (still counted as differences):[/dim]")
        for e in found.items:
            where = f"{escape(e.column or ', '.join(e.detail['key']))}: "
            console.print(f"    {where}{escape(describe(e, show_values))}")
    elif found is not None and found.status == "failed":
        console.print(f"  [dim]no explanations: {escape(found.why or '')}[/dim]")
    if found is not None and found.note:
        console.print(f"  [dim]explanations not looked for: {escape(found.note)}[/dim]")

    _left_out(result, console, max_rows, summary_only)

    if summary_only:
        return

    def _emit(items, total, render, prefix, style):
        # items may be a streaming iterator — sampled() caps it without materializing.
        for kind, val in sampled(items, total, max_rows):
            if kind == "more":
                console.print(f"  [dim]... +{val} more[/dim]")
            else:
                console.print(f"[{style}]{prefix}[/{style}] {escape(render(val))}")

    def row(r):
        return fmt_row(r, result.key, show_values)

    def cell(c):
        return fmt_cell_change(c, show_values)

    _emit(result.removed, s["removed"], row, "-", "red")
    _emit(result.added, s["added"], row, "+", "green")
    _emit(result.changed_cells, s["changed_cells"], cell, "~", "yellow")
    if not show_values and (s["removed"] or s["added"] or s["changed_cells"]):
        console.print("  [dim]values hidden; pass --show-values to print them[/dim]")
