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

"""Dates before 1582-10-15 that differ by exactly the Julian/Gregorian gap are flagged.

Some writers store old dates in the Julian calendar and readers take them as Gregorian, so
the same day reads as a date a few days off. The cell is still reported as changed, with a
note that the gap matches a calendar shift; a real change could match it by chance.
"""

from __future__ import annotations

import datetime as dt
import json
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from lakesift import ParquetSource, diff
from lakesift.cli import app
from lakesift.result import CALENDAR_NOTE

_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _files(tmp_path, old, new, typ):
    pq.write_table(pa.table({"id": [1], "d": pa.array([old], typ)}), tmp_path / "l.parquet")
    pq.write_table(pa.table({"id": [1], "d": pa.array([new], typ)}), tmp_path / "r.parquet")
    return str(tmp_path / "l.parquet"), str(tmp_path / "r.parquet")


def _notes(tmp_path, old, new, typ=pa.date32()):
    l, r = _files(tmp_path, old, new, typ)
    with diff(ParquetSource(l), ParquetSource(r), key=["id"]) as res:
        cells = list(res.changed_cells)
        assert len(cells) == 1
        return cells[0].note


@pytest.mark.parametrize(
    "old, new",
    [
        (dt.date(1500, 1, 1), dt.date(1500, 1, 10)),  # Julian label read as Gregorian
        (dt.date(1500, 1, 10), dt.date(1500, 1, 1)),  # the other way round
        (dt.date(1582, 10, 4), dt.date(1582, 10, 14)),
        (dt.date(1000, 6, 1), dt.date(1000, 6, 7)),
        (dt.date(100, 3, 1), dt.date(100, 3, 1) - dt.timedelta(days=1)),
    ],
)
def test_shift_matching_the_calendar_gap_is_flagged(tmp_path, old, new):
    assert _notes(tmp_path, old, new) == CALENDAR_NOTE


@pytest.mark.parametrize(
    "old, new",
    [
        (dt.date(1500, 1, 1), dt.date(1500, 1, 11)),  # one day more than the gap
        (dt.date(1600, 1, 1), dt.date(1600, 1, 11)),  # after the switch
        (dt.date(1500, 1, 1), dt.date(1500, 1, 2)),
    ],
)
def test_other_changes_are_not_flagged(tmp_path, old, new):
    assert _notes(tmp_path, old, new) is None


def test_timestamps_with_the_same_time_of_day_are_flagged(tmp_path):
    old = dt.datetime(1500, 1, 1, 12, 30)
    typ = pa.timestamp("us")
    assert _notes(tmp_path, old, dt.datetime(1500, 1, 10, 12, 30), typ) == CALENDAR_NOTE
    assert _notes(tmp_path, old, dt.datetime(1500, 1, 10, 12, 31), typ) is None


@pytest.mark.parametrize("fmt", [[], ["--markdown"], ["--show-values"]])
def test_text_outputs_show_the_note(tmp_path, fmt):
    l, r = _files(tmp_path, dt.date(1500, 1, 1), dt.date(1500, 1, 10), pa.date32())
    out = _ANSI.sub("", CliRunner().invoke(app, [l, r, "--key", "id", *fmt]).output)
    assert CALENDAR_NOTE in out


def test_json_carries_the_note(tmp_path):
    l, r = _files(tmp_path, dt.date(1500, 1, 1), dt.date(1500, 1, 10), pa.date32())
    out = json.loads(CliRunner().invoke(app, [l, r, "--key", "id", "--json"]).output)
    assert out["changed_cells"][0]["note"] == CALENDAR_NOTE
    assert out["summary"]["changed"] == 1


def test_web_shows_the_note(tmp_path):
    pytest.importorskip("fastapi")
    import time

    from fastapi.testclient import TestClient

    from lakesift.web.app import create_app
    from lakesift.web.store import RunStore

    l, r = _files(tmp_path, dt.date(1500, 1, 1), dt.date(1500, 1, 10), pa.date32())
    store = RunStore(tmp_path / "history.db")
    client = TestClient(create_app(store))
    resp = client.post("/runs", data={"mode": "diff", "left": l, "right": r, "key": "id"}, follow_redirects=False)
    run_id = int(resp.headers["location"].rsplit("/", 1)[1])
    deadline = time.time() + 15
    while store.get(run_id)["status"] == "running":
        assert time.time() < deadline
        time.sleep(0.02)
    assert CALENDAR_NOTE in client.get(f"/runs/{run_id}").text
