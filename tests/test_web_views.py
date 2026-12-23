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

"""Grid, history strip, example rows and theme of the web UI."""

from __future__ import annotations

import time
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("multipart")

from fastapi.testclient import TestClient  # noqa: E402

from lakesift.web import views  # noqa: E402
from lakesift.web.store import RunStore  # noqa: E402


def _run(i, left, right, status, ts, kind="diff"):
    return {"id": i, "left": left, "right": right, "status": status, "created_at": ts, "kind": kind}


def _ts(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M").timestamp()


# --- pure view models ---
def test_unpinned_strips_versions_only_from_table_operands():
    assert views.unpinned("delta:lake/orders@4") == "delta:lake/orders"
    assert views.unpinned("iceberg:prod/sales.orders@main^") == "iceberg:prod/sales.orders"
    assert views.unpinned("iceberg:prod/sales.orders@^") == "iceberg:prod/sales.orders"
    assert views.unpinned("data/a@b.parquet") == "data/a@b.parquet"  # a file name may contain '@'


def test_grid_rows_are_targets_and_columns_are_days():
    runs = [
        _run(1, "a.parquet", "delta:t@0", "differences", _ts("2026-12-01 02:00")),
        _run(2, "a.parquet", "delta:t@1", "identical", _ts("2026-12-02 02:00")),
        _run(3, "b.parquet", "delta:u@1", "error", _ts("2026-12-02 03:00")),
    ]
    g = views.grid_model(runs)
    assert g["by"] == "day"
    assert [c["bucket"] for c in g["columns"]] == ["2026-12-01", "2026-12-02"]
    rows = {r["target"]: r for r in g["rows"]}
    a = rows["a.parquet → delta:t"]
    assert [c["run"]["id"] if c else None for c in a["cells"]] == [1, 2]
    b = rows["b.parquet → delta:u"]
    assert [c["run"]["id"] if c else None for c in b["cells"]] == [None, 3]
    assert a["latest"]["id"] == 2 and a["total"] == 2


def test_grid_falls_back_to_finer_buckets_and_keeps_latest_run_per_bucket():
    runs = [
        _run(1, "a.parquet", "b.parquet", "differences", _ts("2026-12-01 02:00")),
        _run(2, "a.parquet", "b.parquet", "identical", _ts("2026-12-01 02:00") + 5),
        _run(3, "a.parquet", "b.parquet", "identical", _ts("2026-12-01 02:01")),
    ]
    g = views.grid_model(runs)
    assert g["by"] == "minute"
    cells = g["rows"][0]["cells"]
    assert cells[0]["run"]["id"] == 2 and cells[0]["count"] == 2
    assert views.grid_model(runs, by="day")["columns"][0]["bucket"] == "2026-12-01"


def test_grid_caps_the_number_of_columns_to_the_newest():
    runs = [_run(i, "a", "b", "identical", _ts(f"2026-12-{i:02d} 00:00")) for i in range(1, 21)]
    g = views.grid_model(runs, max_cols=14)
    assert len(g["columns"]) == 14 and g["columns"][-1]["bucket"] == "2026-12-20"


def test_examples_group_cells_by_key_and_bars_scale_to_the_largest():
    cells = [
        {"key": {"id": 1}, "column": "a", "old": 1, "new": 2},
        {"key": {"id": 1}, "column": "b", "old": "x", "new": "y"},
        {"key": {"id": 2}, "column": "a", "old": 3, "new": 4},
    ]
    ex = views.examples_by_key(cells, limit=1)
    assert ex == [{"key": "id=1", "cells": [
        {"column": "a", "old": 1, "new": 2}, {"column": "b", "old": "x", "new": "y"}]}]
    bars = views.column_bars([{"column": "a", "count": 50}, {"column": "b", "count": 5}])
    assert [b["pct"] for b in bars] == [100.0, 10.0]
    assert views.column_bars([]) == []


# --- pages ---
@pytest.fixture()
def client(tmp_path):
    from lakesift.web.app import create_app

    store = RunStore(tmp_path / "history.db")
    c = TestClient(create_app(store))
    c.store = store  # type: ignore[attr-defined]
    return c


def _submit(client, **data):
    r = client.post("/runs", data=data, follow_redirects=False)
    assert r.status_code == 303, r.text
    run_id = int(r.headers["location"].rsplit("/", 1)[1])
    deadline = time.time() + 10
    while client.store.get(run_id)["status"] == "running":
        assert time.time() < deadline
        time.sleep(0.02)
    return client.store.get(run_id)


def test_grid_page_and_detail_show_history_bars_and_examples(client, tmp_path):
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    pq.write_table(pa.table({"id": [1, 2, 3], "v": ["x", "y", "z"], "w": [1, 2, 3]}), a)
    pq.write_table(pa.table({"id": [1, 2, 3], "v": ["x", "Y", "z"], "w": [1, 20, 3]}), b)
    first = _submit(client, mode="diff", left=str(a), right=str(b), key="id")
    pq.write_table(pa.table({"id": [1, 2, 3], "v": ["x", "y", "z"], "w": [1, 2, 3]}), b)  # the fix landed
    second = _submit(client, mode="diff", left=str(a), right=str(b), key="id")
    assert second["status"] == "identical"

    grid = client.get("/grid").text
    assert "Grid" in grid and f"/runs/{second['id']}" in grid and "could not compare" in grid

    detail = client.get(f"/runs/{first['id']}").text
    assert "Changed columns" in detail and 'class="bar"' in detail
    assert "Example rows" in detail and "id=2" in detail
    assert 'class="o">***<' in detail and 'class="n">***<' in detail  # values hidden
    assert 'class="o">y<' not in detail
    assert "This comparison over time" in detail and f"/runs/{second['id']}" in detail

    runs_html = client.get("/runs").text
    assert 'class="strip"' in runs_html


def test_every_page_offers_a_theme_toggle_without_external_assets(client):
    for url in ("/runs", "/grid", "/runs/new", "/environment"):
        html = client.get(url).text
        assert "lsTheme()" in html and 'data-theme="dark"' in html, url
        assert "prefers-color-scheme: dark" in html
        # no CDN: every script/style/font is inline
        assert "<script src=" not in html and "<link rel=\"stylesheet\"" not in html
        assert "https://fonts." not in html and "cdn" not in html.lower()


def test_grid_get_is_still_guarded_by_the_host_check(tmp_path):
    from lakesift.web.app import create_app

    c = TestClient(create_app(RunStore(tmp_path / "h.db"), allowed_hosts={"127.0.0.1", "localhost"}))
    assert c.get("/grid", headers={"host": "evil.example"}).status_code == 400
    assert c.get("/grid", headers={"host": "127.0.0.1:7438"}).status_code == 200


# --- a comparison is its scope, not just its two operands ---------------------------------
# Regression: target_of() ignored the run kind and options, so a schema-only "identical" run
# (or a run restricted to one column) became the latest cell of the full data diff's row and
# painted it green while the data differed.


def _scoped(i, status, ts, kind="diff", **params):
    r = _run(i, "a.parquet", "delta:t@1", status, ts, kind=kind)
    r["key"] = ", ".join(params.get("key", [])) or None
    r["params"] = {"mode": kind, "left": r["left"], "right": r["right"], **params}
    return r


@pytest.mark.parametrize("other", [
    {"kind": "schema"},
    {"kind": "schema", "structural_only": True},
    {"kind": "preview", "key": ["id"]},
    {"kind": "diff", "key": ["id"], "columns": ["v"]},
    {"kind": "diff", "key": ["id"], "exclude": ["w"]},
    {"kind": "diff", "key": ["id"], "tolerance": 0.5},
    {"kind": "diff", "key": ["id"], "ignore_case": True},
    {"kind": "diff", "key": ["id"], "allow_duplicates": True},
    {"kind": "diff", "key": ["other_id"]},
])
def test_runs_of_a_different_scope_are_a_different_target(other):
    full = _scoped(1, "differences", _ts("2026-12-01 02:00"), key=["id"])
    narrow = _scoped(2, "identical", _ts("2026-12-01 03:00"), **other)
    assert views.target_of(full) != views.target_of(narrow)

    g = views.grid_model([full, narrow])
    latest = {r["latest"]["id"]: r for r in g["rows"]}
    assert set(latest) == {1, 2}  # two rows; the full diff's latest is still the red run
    assert views.history_of([full, narrow], full) == [full]


def test_same_scope_still_lines_up_across_versions():
    a = _scoped(1, "differences", _ts("2026-12-01 02:00"), key=["id"], columns=["v"])
    b = _scoped(2, "identical", _ts("2026-12-02 02:00"), key=["id"], columns=["v"])
    b["right"] = "delta:t@2"
    b["params"]["right"] = "delta:t@2"
    assert views.target_of(a) == views.target_of(b)


def test_grid_page_keeps_schema_runs_off_the_data_row(client, tmp_path):
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    pq.write_table(pa.table({"id": [1, 2], "v": ["x", "y"]}), a)
    pq.write_table(pa.table({"id": [1, 2], "v": ["x", "Y"]}), b)
    data = _submit(client, mode="diff", left=str(a), right=str(b), key="id")
    schema = _submit(client, mode="schema", left=str(a), right=str(b))
    assert data["status"] == "differences" and schema["status"] == "identical"

    g = views.grid_model(client.store.list())
    assert len(g["rows"]) == 2
    data_row = next(r for r in g["rows"] if r["latest"]["id"] == data["id"])
    assert [c["run"]["status"] for c in data_row["cells"] if c] == ["differences"]
    html = client.get("/grid").text
    assert "schema only" in html


def test_preview_detail_shows_partition_count_not_the_list(client):
    store = client.store
    run_id = store.create(kind="preview", left="iceberg:c/ns.t@1", right="iceberg:c/ns.t@2",
                          key="id", source_kind="iceberg", params={"mode": "preview"})
    detail = {"files": {"differing": 1}, "scan": {"rows_to_scan": 1, "rows_total": 2, "fraction": 0.5},
              "bounds": {"pure_append": False, "provably_added": 0, "provably_removed": 0,
                         "max_changed_rows": 1}, "identical": False,
              "partitions_touched": [{"dt": "2026-07-15"}, {"dt": "2026-07-16"}, {"dt": "2026-07-17"}]}
    store.finish(run_id, status="differences", summary={}, detail=detail, duration_ms=1)
    html = client.get(f"/runs/{run_id}").text
    row = html.split("Partitions touched", 1)[1].split("</tr>", 1)[0]
    assert ">3<" in row
    assert "dt" not in row and "2026-07-15" not in html
