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

"""Nanosecond values print in full, so a one-nanosecond change is visible.

Python's datetime and time hold microseconds, so these values are carried as DuckDB's own
text. Checked in the human, Markdown and JSON outputs and in the web UI.
"""

from __future__ import annotations

import json
import re
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from lakesift import ParquetSource, diff
from lakesift.cli import app

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
BASE = 1_700_000_000_000_000_001  # 2023-11-14 22:13:20.000000001
OLD_TS, NEW_TS = "2023-11-14 22:13:20.000000001", "2023-11-14 22:13:20.000000002"
OLD_T, NEW_T = "00:00:00.000000001", "00:00:00.000000002"


@pytest.fixture()
def files(tmp_path):
    left = pa.table(
        {
            "id": [1, 2],
            "ts": pa.array([BASE, BASE], pa.timestamp("ns")),
            "t": pa.array([1, 1], pa.time64("ns")),
        }
    )
    right = pa.table(
        {
            "id": [1, 3],
            "ts": pa.array([BASE + 1, BASE], pa.timestamp("ns")),
            "t": pa.array([2, 1], pa.time64("ns")),
        }
    )
    lp, rp = tmp_path / "l.parquet", tmp_path / "r.parquet"
    pq.write_table(left, lp)
    pq.write_table(right, rp)
    return str(lp), str(rp)


def _reads_time_ns(path) -> bool:
    return str(duckdb.read_parquet(path).types[2]) == "TIME_NS"


@pytest.fixture()
def pair(files):
    if not _reads_time_ns(files[0]):
        pytest.skip("this DuckDB reads a nanosecond TIME as microseconds")
    return files


def test_a_duckdb_that_drops_nanoseconds_is_refused(files):
    """Some 1.5 versions read a nanosecond TIME as microseconds: an error, never "same"."""
    if _reads_time_ns(files[0]):
        pytest.skip("this DuckDB keeps the nanoseconds")
    r = CliRunner().invoke(app, [*files, "--key", "id"])
    assert r.exit_code == 2 and "nanosecond" in r.output


def _cli(*args):
    r = CliRunner().invoke(app, list(args))
    return _ANSI.sub("", r.output)


@pytest.mark.parametrize("fmt", [[], ["--markdown"]])
def test_text_outputs_show_the_nanoseconds(pair, fmt):
    out = _cli(*pair, "--key", "id", "--show-values", *fmt)
    for v in (OLD_TS, NEW_TS, OLD_T, NEW_T):
        assert v in out, v


def test_json_output_shows_the_nanoseconds(pair):
    out = json.loads(_cli(*pair, "--key", "id", "--show-values", "--json"))
    cells = {c["column"]: (c["old"], c["new"]) for c in out["changed_cells"]}
    assert cells == {"ts": (OLD_TS, NEW_TS), "t": (OLD_T, NEW_T)}
    assert out["removed"] == [{"id": 2, "ts": OLD_TS, "t": OLD_T}]


def test_api_values_are_exact_text(pair):
    with diff(ParquetSource(pair[0]), ParquetSource(pair[1]), key=["id"]) as res:
        cells = {c.column: (c.old, c.new) for c in res.changed_cells}
        assert cells["ts"] == (OLD_TS, NEW_TS)


def test_nanosecond_key_prints_in_full(tmp_path):
    left = pa.table({"k": pa.array([BASE], pa.timestamp("ns")), "v": [1]})
    right = pa.table({"k": pa.array([BASE + 1], pa.timestamp("ns")), "v": [1]})
    pq.write_table(left, tmp_path / "l.parquet")
    pq.write_table(right, tmp_path / "r.parquet")
    out = _cli(str(tmp_path / "l.parquet"), str(tmp_path / "r.parquet"), "--key", "k")
    assert OLD_TS in out and NEW_TS in out


pytest.importorskip("fastapi")


def test_web_shows_the_nanoseconds(tmp_path, pair):
    from fastapi.testclient import TestClient

    from lakesift.web.app import create_app
    from lakesift.web.store import RunStore

    store = RunStore(tmp_path / "history.db")
    client = TestClient(create_app(store, show_values=True))
    r = client.post(
        "/runs", data={"mode": "diff", "left": pair[0], "right": pair[1], "key": "id"},
        follow_redirects=False,
    )
    run_id = int(r.headers["location"].rsplit("/", 1)[1])
    deadline = time.time() + 15
    while store.get(run_id)["status"] == "running":
        assert time.time() < deadline
        time.sleep(0.02)
    page = client.get(f"/runs/{run_id}").text
    for v in (OLD_TS, NEW_TS, OLD_T, NEW_T):
        assert v in page, v
