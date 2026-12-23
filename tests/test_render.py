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

"""human renderer output."""

from __future__ import annotations

from rich.console import Console

from lakesift.render.human import render_human
from lakesift.result import CellChange, DiffResult


def _render(result: DiffResult, **kw) -> str:
    # capture plain text only, no color/markup
    console = Console(record=True, no_color=True, width=200, markup=True)
    render_human(result, console=console, **kw)
    return console.export_text()


def test_changed_cell_shows_key():
    """A key like [id=3] must be shown verbatim, not eaten by rich markup."""
    result = DiffResult(
        key=["id"],
        changed_cells=[CellChange(key={"id": 3}, column="name", old="c", new="C")],
        changed_rows=1,
    )
    out = _render(result, show_values=True)
    assert "[id=3]" in out
    assert "name" in out and "'c'" in out and "'C'" in out


def test_empty_result_message():
    out = _render(DiffResult(key=["id"]))
    assert "no differences" in out
