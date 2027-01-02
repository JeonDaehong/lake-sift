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

"""Markdown output — a diff summary that renders in a GitHub PR comment or in
`$GITHUB_STEP_SUMMARY`. Same information as the human renderer, laid out for review.
"""

from __future__ import annotations

import re

from typing import TYPE_CHECKING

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

# Per-kind bullet symbol for a schema-change line; the shared type trailer follows.
_SCHEMA_SYMBOL = {"added": "➕", "removed": "➖", "type_changed": "🔁"}


def _schema_bullets(result) -> list[str]:
    """Schema deltas as Markdown bullets, with a heading (empty when there are none)."""
    if not result.schema_changes:
        return []
    return (
        ["**Schema changes**", ""]
        + [f"- {_SCHEMA_SYMBOL[c.kind]} `{c.column}`{schema_detail(c)}" for c in result.schema_changes]
        + [""]
    )


def render_preview_markdown(
    preview: "PreviewResult", *, title: str = "lake-sift preview", show_values: bool = False
) -> str:
    """Render a metadata-only preview as a Markdown report (PR comment / step summary).

    Partition values are shown only with `show_values`."""
    lines: list[str] = [f"### {title}", ""]

    if preview.is_empty():
        lines.append(
            "✅ **Provably identical** — every data file is shared between the two sides, "
            "so no data had to be read."
        )
        return "\n".join(lines) + "\n"

    lines += _schema_bullets(preview)
    lines += [
        "**Blast radius** — from metadata only, no data read",
        "",
        "| | | |",
        "| --- | ---: | --- |",
    ]
    lines += [f"| {label} | {value} | {note} |" for label, value, note in preview_facts(preview, show_values)]
    lines.append("")

    bounds = preview_bounds(preview)
    if bounds:
        lines += ["**Proof** — from key ranges", "", "| | | |", "| --- | ---: | --- |"]
        lines += [f"| {label} | {value} | {note} |" for label, value, note in bounds]
        lines.append("")
    elif preview.key_may_be_null:
        lines += [f"> {NULL_KEY_NOTE}", ""]

    if preview.has_deletes:
        lines += ["> Note: merge-on-read delete files present.", ""]

    return "\n".join(lines).rstrip() + "\n"


def _plain(text: str) -> str:
    """Text whose shown values (the start of an offset) are not read as Markdown or HTML."""
    return re.sub(r"([\\`*_<>\[\]@])", r"\\\1", text)


def _sample(items, total: int, render, max_rows: int) -> list[str]:
    """Collect up to max_rows rendered lines, appending a '… +N more' marker."""
    return [
        f"… +{val} more" if kind == "more" else render(val)
        for kind, val in sampled(items, total, max_rows)
    ]


def _not_verified(result: DiffResult) -> list[str]:
    if not result.not_verified:
        return []
    return ["**Not verified**", "",
            *(f"- {i['side']}: {_plain(i['text'])}" for i in result.not_verified), ""]


def _left_out(result: DiffResult, max_rows: int, summary_only: bool) -> list[str]:
    """What the options left out, with the keys `--changed-after` set aside that differ."""
    if not result.left_out:
        return []
    lines = ["**Left out or counted as equal by options**", ""]
    lines += [f"- {_plain(i['text'])}" for i in result.left_out] + [""]
    differing = sum(i["count"] for i in result.left_out if i["what"] == "differing_keys")
    if summary_only or not differing:
        return lines
    return lines + _details(
        "Keys set aside that differ", _sample(result.changed_after, differing, fmt_late, max_rows)
    ) + [""]


def _details(title: str, body: list[str]) -> list[str]:
    """A folded code block. Data goes in a code fence so none of it is read as Markdown/HTML: in
    a PR comment an "@name" cell would ping that user and a "</details>" cell would break the
    report. The fence is longer than any backtick run in the data, so it cannot be closed early."""
    longest = max((len(m) for line in body for m in re.findall(r"`+", line)), default=0)
    fence = "`" * max(3, longest + 1)
    return [f"<details><summary>{title}</summary>", "", fence + "text", *body, fence, "", "</details>"]


def render_markdown(
    result: DiffResult,
    *,
    title: str = "lake-sift",
    max_rows: int = DEFAULT_MAX_ROWS,
    top_columns: int = 5,
    summary_only: bool = False,
    show_values: bool = False,
) -> str:
    """Render `result` as a GitHub-flavored Markdown report string.

    Rows and cells show the key and column names; other values are masked as `***` unless
    `show_values`. A report meant for a PR comment or job summary should keep the default.
    """
    lines: list[str] = [f"### {title}", ""]

    if result.is_empty():
        if result.not_verified:
            lines.append("⚠️ **No differences** in the values this user was shown.")
        elif result.left_something_out():
            lines.append("✅ **No differences** in what was compared.")
        else:
            lines.append("✅ **No differences** — the datasets are identical.")
        lines += ["", *_not_verified(result), *_left_out(result, max_rows, summary_only)]
        return "\n".join(lines).rstrip() + "\n"

    s = result.summary()
    lines += [
        "| Change | Count |",
        "| --- | ---: |",
        f"| ➕ added rows | {s['added']} |",
        f"| ➖ removed rows | {s['removed']} |",
        f"| 🔁 changed rows | {s['changed']} |",
        f"| &nbsp;&nbsp;↳ changed cells | {s['changed_cells']} |",
        f"| 🧬 schema changes | {s['schema_changes']} |",
        "",
        *_not_verified(result),
    ]

    # Top-K columns by changed cells.
    if top_columns > 0 and result.changed_by_column:
        top, rest = top_split(result.changed_by_column, top_columns)
        parts = ", ".join(f"`{col}` ({n})" for col, n in top)
        if rest > 0:
            parts += f", … +{rest} more"
        lines += [f"**Top changed columns:** {parts}", ""]

    lines += _schema_bullets(result)

    found = result.explanations
    if found is not None and found.items:
        lines += ["**Possible explanations** (still counted as differences)", ""]
        lines += [
            f"- {', '.join(f'`{c}`' for c in ([e.column] if e.column else e.detail['key']))}: "
            f"{_plain(describe(e, show_values))}"
            for e in found.items
        ] + [""]
    elif found is not None and found.status == "failed":
        lines += [f"_No explanations: {found.why}_", ""]
    if found is not None and found.note:
        lines += [f"Explanations not looked for: {_plain(found.note)}", ""]

    lines += _left_out(result, max_rows, summary_only)

    if summary_only:
        return "\n".join(lines).rstrip() + "\n"

    removed = _sample(
        result.removed, s["removed"], lambda r: f"➖ {fmt_row(r, result.key, show_values)}", max_rows
    )
    added = _sample(
        result.added, s["added"], lambda r: f"➕ {fmt_row(r, result.key, show_values)}", max_rows
    )
    changed = _sample(
        result.changed_cells,
        s["changed_cells"],
        lambda c: f"🔁 {fmt_cell_change(c, show_values)}",
        max_rows,
    )

    body = removed + added + changed
    if body:
        # Collapse the row detail so the summary table stays the headline.
        lines += _details("Sample changes", body)
        if not show_values:
            lines.append("")
            lines.append("_Values other than the key are hidden (`***`)._")

    return "\n".join(lines).rstrip() + "\n"
