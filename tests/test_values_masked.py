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

"""Cell values stay out of every output unless asked for.

Each test plants a distinctive value in a non-key column and checks it does not appear in
the output, while the key, the column name and the counts do. `--show-values` (or
`show_values=True`) is the only way to print it.
"""

from __future__ import annotations

import json
import sqlite3
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from lakesift.cli import app

SECRET_OLD = "s3cr3t-old-value"
SECRET_NEW = "s3cr3t-new-value"
SECRET_ROW = "s3cr3t-row-value"
runner = CliRunner()


@pytest.fixture()
def pair(tmp_path):
    """id 1 unchanged, id 2 changed (v: old -> new, n: NULL -> 7), id 3 removed, id 4 added."""
    left = tmp_path / "left.parquet"
    right = tmp_path / "right.parquet"
    pq.write_table(pa.table({
        "id": [1, 2, 3],
        "v": ["same", SECRET_OLD, SECRET_ROW],
        "n": pa.array([1, None, 3], pa.int64()),
    }), left)
    pq.write_table(pa.table({
        "id": [1, 2, 4],
        "v": ["same", SECRET_NEW, SECRET_ROW],
        "n": pa.array([1, 7, 4], pa.int64()),
    }), right)
    return str(left), str(right)


def _no_secrets(text: str) -> None:
    for s in (SECRET_OLD, SECRET_NEW, SECRET_ROW):
        assert s not in text, f"{s!r} leaked:\n{text}"


@pytest.mark.parametrize("flags", [[], ["--markdown"], ["--json"], ["--sample", "100"],
                                   ["--markdown", "--sample", "0"]])
def test_cli_hides_values_by_default(pair, flags):
    r = runner.invoke(app, [*pair, "-k", "id", *flags])
    assert r.exit_code == 1, r.output
    _no_secrets(r.output)
    if "0" not in flags:  # --sample 0 lists no rows at all
        assert "id=2" in r.output or '"id":2' in r.output  # the key is shown
    if "--json" not in flags and "0" not in flags:
        assert "***" in r.output


def test_cli_human_shows_key_column_and_null(pair):
    r = runner.invoke(app, [*pair, "-k", "id"])
    out = r.output
    assert "[id=2] v: *** → ***" in out
    assert "[id=2] n: None → ***" in out  # a NULL stays visible as NULL
    assert "- id=3" in out and "+ id=4" in out
    assert "v=" not in out  # added/removed rows carry their key only
    assert "--show-values" in out


def test_cli_json_masks_and_says_so(pair):
    r = runner.invoke(app, [*pair, "-k", "id", "--json"])
    doc = json.loads(r.output)
    assert doc["values"] == "masked"
    assert doc["added"] == [{"id": 4}] and doc["removed"] == [{"id": 3}]
    cells = {c["column"]: c for c in doc["changed_cells"]}
    assert cells["v"] == {"key": {"id": 2}, "column": "v", "old": "***", "new": "***"}
    assert cells["n"]["old"] is None and cells["n"]["new"] == "***"
    assert doc["summary"]["changed_cells"] == 2


@pytest.mark.parametrize("flags", [[], ["--markdown"], ["--json"]])
def test_show_values_prints_them(pair, flags):
    r = runner.invoke(app, [*pair, "-k", "id", "--show-values", *flags])
    assert r.exit_code == 1
    for s in (SECRET_OLD, SECRET_NEW, SECRET_ROW):
        assert s in r.output
    if "--json" in flags:
        assert json.loads(r.output)["values"] == "shown"


def test_summary_has_no_values(pair):
    r = runner.invoke(app, [*pair, "-k", "id", "--summary", "--markdown"])
    _no_secrets(r.output)
    assert "`v` (1)" in r.output


def test_library_serialization_masks_by_default(pair):
    from lakesift import ParquetSource, diff

    with diff(ParquetSource(pair[0]), ParquetSource(pair[1]), key=["id"]) as r:
        _no_secrets(r.to_json())
        assert SECRET_OLD in r.to_json(show_values=True)
        # the iterators are the explicit, raw API
        assert any(c.old == SECRET_OLD for c in r.changed_cells)


# --- web UI ---------------------------------------------------------------------------------

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from lakesift.web.store import RunStore  # noqa: E402


def _client(tmp_path, **kw):
    from lakesift.web.app import create_app

    store = RunStore(tmp_path / "history.db")
    c = TestClient(create_app(store, **kw))
    c.store = store  # type: ignore[attr-defined]
    return c


def _submit(client, **data):
    r = client.post("/runs", data=data, follow_redirects=False)
    assert r.status_code == 303, r.text
    run_id = int(r.headers["location"].rsplit("/", 1)[1])
    deadline = time.time() + 15
    while client.store.get(run_id)["status"] == "running":
        assert time.time() < deadline
        time.sleep(0.02)
    return run_id


def _db_text(client) -> str:
    con = sqlite3.connect(client.store.path)
    try:
        return "\n".join(str(r) for r in con.execute("SELECT summary, detail, error FROM runs"))
    finally:
        con.close()


def test_web_does_not_store_or_show_values(tmp_path, pair):
    c = _client(tmp_path)
    run_id = _submit(c, mode="diff", left=pair[0], right=pair[1], key="id")
    _no_secrets(_db_text(c))
    page = c.get(f"/runs/{run_id}").text
    _no_secrets(page)
    assert "id=2" in page and "Values other than the key are hidden" in page
    raw = c.get(f"/runs/{run_id}/json")
    _no_secrets(raw.text)
    assert raw.json()["detail"]["values"] == "masked"
    assert raw.json()["detail"]["added"] == [{"id": 4}]


def test_web_hides_values_already_in_history(tmp_path, pair):
    """A run stored with values (an older version, or --show-values) is hidden on screen
    and in /json, and left untouched in the database."""
    shown = _client(tmp_path, show_values=True)
    run_id = _submit(shown, mode="diff", left=pair[0], right=pair[1], key="id")
    assert SECRET_OLD in _db_text(shown)
    assert SECRET_OLD in shown.get(f"/runs/{run_id}").text

    hidden = _client(tmp_path)  # same database, default settings
    _no_secrets(hidden.get(f"/runs/{run_id}").text)
    _no_secrets(hidden.get(f"/runs/{run_id}/json").text)
    assert SECRET_OLD in _db_text(hidden)  # nothing was deleted or rewritten


def test_server_flag_exists():
    from lakesift.web.server import _build_parser

    assert _build_parser().parse_args(["--show-values"]).show_values is True
    assert _build_parser().parse_args([]).show_values is False
