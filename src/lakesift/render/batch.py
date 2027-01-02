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

"""The one-page report of `lake-sift batch`, for a terminal and as Markdown."""

from __future__ import annotations

from typing import TYPE_CHECKING

from rich.console import Console
from rich.markup import escape

from lakesift.render._shared import fmt_rows
from lakesift.render.markdown import _plain

if TYPE_CHECKING:
    from lakesift.batch import Outcome, Report


def _line(text: str) -> str:
    return "".join(c if c.isprintable() else "?" for c in text)


def _detail(o: "Outcome") -> str:
    """What to say about a table on its line."""
    if o.reason:
        return o.reason
    rows, s = o.result["rows"], o.result["summary"]
    if o.status == "equal":
        return "0 rows on both sides (allowed)" if not rows["left"] else fmt_rows(rows["left"])
    text = f"+{s['added']:,} -{s['removed']:,} ~{s['changed']:,}"
    if s["schema_changes"]:
        text += f", {s['schema_changes']} schema change{'s' if s['schema_changes'] > 1 else ''}"
    empty = [side for side in ("left", "right") if not rows[side]]
    if empty:
        text += f"; 0 rows on {'both sides' if len(empty) == 2 else 'the ' + empty[0]}"
    return text


def _more(o: "Outcome") -> list[str]:
    """Lines below a table: what nobody verified, what its options left out, and inputs that could
    not be watched."""
    unverified = [f"not verified: {i['side']}: {i['text']}" for i in o.result.get("not_verified") or []]
    left_out = [i["text"] for i in o.result.get("left_out") or [] if i["count"] and i["what"] != "renamed"]
    notes = [f"note: {n}" for n in o.result.get("notes") or []]
    if o.earlier:
        notes.append(f"earlier result, compared {o.earlier}")
    return [_line(t) for t in (*unverified, *_groups(o.result.get("groups")), *left_out, *notes)]


_SHOWN = 5


def _groups(g: dict | None) -> list[str]:
    """Row counts per day or value: those that differ, and days without rows."""
    if not g:
        return []
    what = g["by"] + "s"
    some = [f"{'NULL' if r['value'] is None else r['value']} ({r['left']:,} / {r['right']:,})"
            for r in g["rows"][:_SHOWN]]
    text = f"{g['column']}: {g['differing']:,} of {g['groups']:,} {what} have different row counts"
    if some:
        text += ": " + ", ".join(some) + (", ..." if g["differing"] > len(some) else "")
    lines = [text]
    empty = g["empty_days"]
    if empty and empty["count"]:
        days = [a if a == b else f"{a} to {b}" for a, b in empty["ranges"][:_SHOWN]]
        lines.append(f"{g['column']}: no rows on either side on {empty['count']:,} "
                     f"day{'s' if empty['count'] > 1 else ''}: " + ", ".join(days)
                     + (", ..." if len(empty["ranges"]) > len(days) else ""))
    return lines


_ORDER = (("not checked", "red"), ("different", "yellow"), ("equal", "green"))


def render_batch_human(report: "Report", console: Console) -> None:
    console.print(escape(report.headline()))
    for note in report.notes:
        console.print(escape(f"note: {note}"))
    width = min(40, max(len(_line(o.table.name)) for o in report.outcomes))
    for status, color in _ORDER:
        outcomes = report.named(status)
        if not outcomes:
            continue
        console.print(f"\n[{color}]{status}[/{color}]")
        for o in outcomes:
            console.print(escape(f"  {_line(o.table.name):<{width}}  {_line(_detail(o))}"))
            for line in _more(o):
                console.print(escape(f"  {'':<{width}}  {line}"))


def _cell(text: str) -> str:
    return _plain(_line(text)).replace("|", "\\|")


def render_batch_markdown(report: "Report") -> str:
    icon = {0: "✅", 1: "⚠️", 2: "❌"}[report.exit_code]
    lines = ["### lake-sift", "", f"{icon} **{report.headline()}**", ""]
    lines += [f"- {_plain(n)}" for n in report.notes] + ([""] if report.notes else [])
    for status, _ in _ORDER:
        outcomes = report.named(status)
        if not outcomes:
            continue
        table = ["| Table | Result |", "|---|---|"]
        table += [f"| {_cell(o.table.name)} | " + "<br>".join(_cell(t) for t in (_detail(o), *_more(o)))
                  + " |" for o in outcomes]
        title = f"{status.capitalize()} ({len(outcomes):,})"
        if status == "equal":
            lines += [f"<details><summary>{title}</summary>", "", *table, "", "</details>", ""]
        else:
            lines += [f"**{title}**", "", *table, ""]
    return "\n".join(lines).rstrip() + "\n"
