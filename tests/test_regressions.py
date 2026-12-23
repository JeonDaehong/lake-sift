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

"""Regression tests for correctness bugs found in the 2026-12 audit.

Each test was written to fail on the code before its fix. Grouped by bug; the commit that
fixes a bug adds its tests here.
"""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakesift import ParquetSource, diff
from lakesift.core import DiffError


def _src(tmp_path, name, table: pa.Table) -> ParquetSource:
    path = tmp_path / f"{name}.parquet"
    pq.write_table(table, path)
    return ParquetSource(str(path))


# --- --allow-duplicates must compare duplicate-key rows as multisets -------------------
# Before: the check was only skipped, so the key join fanned out (N x M) and a row present
# twice on one side and once on the other was reported as *identical* (exit 0).


def test_allow_duplicates_detects_multiplicity_difference(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 1, 2], "v": ["x", "x", "y"]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 2], "v": ["x", "y"]}))
    with diff(left, right, key=["id"], allow_duplicates=True) as res:
        assert not res.is_empty()
        assert res.summary()["removed"] == 1
        assert list(res.removed) == [{"id": 1, "v": "x"}]
        assert res.summary()["added"] == 0


def test_allow_duplicates_same_multiset_in_other_order_is_empty(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 1], "v": ["x", "y"]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 1], "v": ["y", "x"]}))
    with diff(left, right, key=["id"], allow_duplicates=True) as res:
        assert res.is_empty(), res.summary()


def test_allow_duplicates_changed_value_in_duplicate_group(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 1, 2, 3], "v": ["x", "y", "a", "b"]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 1, 2, 3], "v": ["x", "z", "a", "B"]}))
    with diff(left, right, key=["id"], allow_duplicates=True) as res:
        s = res.summary()
        # the duplicate group shows as one removed + one added row (no cell pairing exists)
        assert (s["removed"], s["added"]) == (1, 1)
        assert list(res.removed) == [{"id": 1, "v": "y"}]
        assert list(res.added) == [{"id": 1, "v": "z"}]
        # unique keys keep the normal cell-level diff
        assert s["changed"] == 1
        assert [(c.key, c.old, c.new) for c in res.changed_cells] == [({"id": 3}, "b", "B")]


# --- NULL in a key column is an error -----------------------------------------------------
# Before: the key join used IS NOT DISTINCT FROM, so a NULL-key row on the left was paired
# with an unrelated NULL-key row on the right and compared cell by cell.


def test_null_key_is_an_error(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": pa.array([None, 1], pa.int64()), "v": ["a", "b"]}))
    right = _src(tmp_path, "r", pa.table({"id": pa.array([None, 1], pa.int64()), "v": ["a", "b"]}))
    with pytest.raises(DiffError, match="NULL"):
        diff(left, right, key=["id"])


def test_null_in_one_part_of_composite_key_is_an_error(tmp_path):
    t = pa.table({"a": [1, 1], "b": pa.array([None, 2], pa.int64()), "v": ["x", "y"]})
    left = _src(tmp_path, "l", t)
    right = _src(tmp_path, "r", pa.table({"a": [1], "b": [2], "v": ["y"]}))
    with pytest.raises(DiffError, match="left.*NULL"):
        diff(left, right, key=["a", "b"])


# --- a column whose type changed must not be compared through an implicit cast -----------
# Before: VARCHAR '01' vs INTEGER 1 went through DuckDB's implicit VARCHAR->INTEGER cast and
# compared equal, so the cell change was silently dropped (only the schema change showed).


def test_retyped_text_vs_int_cell_is_reported(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 2], "v": ["01", "2"]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 2], "v": [1, 2]}))
    with diff(left, right, key=["id"]) as res:
        assert [c.key for c in res.changed_cells] == [{"id": 1}]
        assert res.summary()["changed_cells"] == 1


def test_retyped_int_widening_is_not_a_cell_change(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1], "v": pa.array([5], pa.int32())}))
    right = _src(tmp_path, "r", pa.table({"id": [1], "v": pa.array([5], pa.int64())}))
    with diff(left, right, key=["id"]) as res:
        assert res.summary()["changed_cells"] == 0
        assert [c.kind for c in res.schema_changes] == ["type_changed"]


# --- results must not depend on the machine's time zone ------------------------------------
# Before: DuckDB used the host's local zone to relate TIMESTAMP and TIMESTAMPTZ, so the same
# files diffed differently on a UTC CI runner and on a laptop in Asia/Seoul.

import datetime as _dt


def _ts_pair(tmp_path, naive_hour: int):
    naive = pa.array([_dt.datetime(2024, 1, 1, naive_hour)], pa.timestamp("us"))
    aware = pa.array([_dt.datetime(2024, 1, 1, 0, tzinfo=_dt.timezone.utc)], pa.timestamp("us", tz="UTC"))
    left = _src(tmp_path, f"l{naive_hour}", pa.table({"id": [1], "ts": naive}))
    right = _src(tmp_path, f"r{naive_hour}", pa.table({"id": [1], "ts": aware}))
    return left, right


def test_naive_timestamp_is_read_as_utc(tmp_path):
    left, right = _ts_pair(tmp_path, 0)
    with diff(left, right, key=["id"]) as res:
        assert res.summary()["changed_cells"] == 0
    left, right = _ts_pair(tmp_path, 9)
    with diff(left, right, key=["id"]) as res:
        assert res.summary()["changed_cells"] == 1


def test_timestamptz_values_are_reported_in_utc(tmp_path):
    t = lambda h: pa.array([_dt.datetime(2024, 1, 1, h, tzinfo=_dt.timezone.utc)], pa.timestamp("us", tz="UTC"))
    left = _src(tmp_path, "l", pa.table({"id": [1], "ts": t(0)}))
    right = _src(tmp_path, "r", pa.table({"id": [1], "ts": t(1)}))
    with diff(left, right, key=["id"]) as res:
        (cell,) = list(res.changed_cells)
        assert cell.new.utcoffset() == _dt.timedelta(0)


# --- --tolerance: equal non-finite values, and only numeric-vs-numeric -------------------
# Before: abs(NaN - NaN) and abs(inf - inf) are NaN, never <= tol, so identical NaN/inf
# cells were reported as changed only when a tolerance was given. And a column that was
# numeric on the left but text on the right crashed with a Binder error (exit 2).


def test_tolerance_keeps_equal_nan_and_inf_equal(tmp_path):
    t = pa.table({"id": [1, 2, 3], "v": [float("nan"), float("inf"), float("-inf")]})
    left, right = _src(tmp_path, "l", t), _src(tmp_path, "r", t)
    with diff(left, right, key=["id"], tolerance=0.01) as res:
        assert res.is_empty(), res.summary()


def test_tolerance_still_flags_nan_vs_number(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 2], "v": [float("nan"), 1.0]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 2], "v": [1.0, 1.005]}))
    with diff(left, right, key=["id"], tolerance=0.01) as res:
        assert [c.key for c in res.changed_cells] == [{"id": 1}]


def test_tolerance_ignored_for_numeric_vs_text_column(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1], "v": [1.0]}))
    right = _src(tmp_path, "r", pa.table({"id": [1], "v": ["abc"]}))
    with diff(left, right, key=["id"], tolerance=0.1) as res:
        assert res.summary()["changed_cells"] == 1


# --- an error while streaming/rendering results is exit 2, not 1 --------------------------
# Before: rendering ran outside the error handler, so a failure mid-stream (a file vanishing,
# a dropped S3 connection, a broken pipe) escaped as a traceback with exit 1, which means
# "differences found". The Action then reported a diff instead of an error, and with
# fail-on-diff=false the failed run passed.

from typer.testing import CliRunner

from lakesift import cli as _cli
from lakesift.result import DiffResult


@pytest.mark.parametrize("flag", [[], ["--json"], ["--markdown"]])
def test_render_failure_exits_2(tmp_path, monkeypatch, flag):
    t = pa.table({"id": [1], "v": ["a"]})
    pq.write_table(t, tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [1], "v": ["b"]}), tmp_path / "b.parquet")

    def boom(*a, **k):
        raise OSError("connection reset while streaming")

    monkeypatch.setattr(_cli, "render_human", boom)
    monkeypatch.setattr(_cli, "render_markdown", boom)
    monkeypatch.setattr(DiffResult, "write_json", boom)
    r = CliRunner().invoke(_cli.app, [str(tmp_path / "a.parquet"), str(tmp_path / "b.parquet"), "-k", "id", *flag])
    assert r.exit_code == 2, r.output


# --- --json must be strict JSON even with NaN / Infinity values ----------------------------
# Before: json.dumps wrote bare NaN / Infinity tokens, which jq and most JSON parsers reject.

import io as _io
import json as _json


def _strict_loads(text):
    def bad(token):
        raise ValueError(f"non-standard JSON token {token}")

    return _json.loads(text, parse_constant=bad)


def test_json_output_is_strict_with_non_finite_floats(tmp_path):
    left = _src(tmp_path, "l", pa.table({"id": [1, 2], "v": [float("nan"), 1.0]}))
    right = _src(tmp_path, "r", pa.table({"id": [1, 3], "v": [2.0, float("inf")]}))
    with diff(left, right, key=["id"]) as res:
        buf = _io.StringIO()
        res.write_json(buf, show_values=True)
        doc = _strict_loads(buf.getvalue())
        assert doc["added"] == [{"id": 3, "v": "Infinity"}]
        assert doc["changed_cells"][0]["old"] == "NaN"
        _strict_loads(res.to_json(show_values=True))
        _strict_loads(res.to_json())


# --- the composite Action must not paste expressions into shell scripts ----------------------
# Before: `run:` blocks interpolated ${{ inputs.* }} directly into bash, so an input that
# carries attacker-influenced text (a PR branch name, a path from a PR) could run commands
# (GitHub's "script injection"). Values must reach the script through `env:`.

import pathlib as _pathlib


def _run_blocks(text: str):
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.lstrip()
        if stripped.startswith("run:"):
            indent = len(line) - len(stripped)
            block = [stripped[4:]]
            i += 1
            while i < len(lines) and (not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > indent):
                block.append(lines[i])
                i += 1
            yield "\n".join(block)
            continue
        i += 1


def test_action_run_blocks_have_no_expression_interpolation():
    text = (_pathlib.Path(__file__).parent.parent / "action.yml").read_text(encoding="utf-8")
    blocks = list(_run_blocks(text))
    assert blocks, "no run: blocks found"
    offenders = [b for b in blocks if "${{" in b]
    assert not offenders, offenders[0][:300]


# --- data values must not be interpreted as Markdown in the report -------------------------
# Before: sample rows went into the PR-comment Markdown verbatim, so a cell value such as
# "@someone" pinged that GitHub user and "</details>" or "# heading" broke the report.

from lakesift.render.markdown import render_markdown


def test_markdown_samples_are_inert(tmp_path):
    evil = "@octocat </details> # owned ```"
    left = _src(tmp_path, "l", pa.table({"id": [1], "v": ["a"]}))
    right = _src(tmp_path, "r", pa.table({"id": [1], "v": [evil]}))
    with diff(left, right, key=["id"]) as res:
        md = render_markdown(res, show_values=True)
    body = md.split("<details><summary>Sample changes</summary>", 1)[1]
    fence = body.strip().splitlines()[0].removesuffix("text")
    assert set(fence) == {"`"} and len(fence) > 3  # longer than any backtick run in the data
    inside = body.split(fence)[1]
    assert evil in inside
    assert md.count("</details>") == 1 + body.count(evil)  # only the real closing tag outside
    outside = md.replace(inside, "")
    assert "@octocat" not in outside


# --- --tolerance must be a finite, non-negative number --------------------------------------
# Before: repr(nan) / repr(inf) were pasted into SQL as the identifiers `nan` / `inf` and failed
# with a Binder error, and a negative tolerance silently made every non-identical value differ.


@pytest.mark.parametrize("tol", [float("nan"), float("inf"), -0.5])
def test_invalid_tolerance_is_a_clear_error(tmp_path, tol):
    t = pa.table({"id": [1], "v": [1.0]})
    with pytest.raises(DiffError, match="tolerance"):
        diff(_src(tmp_path, "l", t), _src(tmp_path, "r", t), key=["id"], tolerance=tol)


def test_human_output_prints_timestamps_and_decimals_plainly(tmp_path):
    """Values used to print as `datetime.datetime(2024, 1, 1, 0, 0)` / `Decimal('1.50')`."""
    import datetime as dt
    import decimal

    from lakesift.render._shared import fmt_cell_change, fmt_pairs
    from lakesift.result import CellChange

    row = {"id": 1, "ts": dt.datetime(2024, 1, 2, 3, 4, 5, 6), "d": dt.date(2024, 1, 2),
           "tz": dt.datetime(2024, 1, 2, tzinfo=dt.timezone.utc), "n": decimal.Decimal("1.50"),
           "s": "x"}
    out = fmt_pairs(row)
    assert "datetime" not in out and "Decimal" not in out
    assert out == ("id=1, ts=2024-01-02 03:04:05.000006, d=2024-01-02, "
                   "tz=2024-01-02 00:00:00+00:00, n=1.50, s='x'")
    c = CellChange(key={"id": 1}, column="ts", old=dt.datetime(2024, 1, 1), new=None)
    assert fmt_cell_change(c, show_values=True) == "[id=1] ts: 2024-01-01 00:00:00 → None"


def test_diff_caps_engine_memory_and_spills(tmp_path):
    """A 10M-row diff used to take ~2-4 GB: DuckDB's default cap is 80% of RAM."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from lakesift import diff
    from lakesift.sources import ParquetSource

    for name in ("a", "b"):
        pq.write_table(pa.table({"id": [1, 2], "v": ["x", "y" if name == "a" else "z"]}),
                       tmp_path / f"{name}.parquet")
    left, right = ParquetSource(str(tmp_path / "a.parquet")), ParquetSource(str(tmp_path / "b.parquet"))
    with diff(left, right, key=["id"]) as res:
        limit = res._resource.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        assert limit.endswith("GiB") and float(limit.split()[0]) <= 2
        assert res.summary()["changed_cells"] == 1
    with diff(left, right, key=["id"], memory_limit="256MB") as res:
        assert "MiB" in res._resource.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    import pytest

    from lakesift.core import DiffError

    with pytest.raises(DiffError, match="memory limit"):
        diff(left, right, key=["id"], memory_limit="lots")


def test_pytz_is_a_declared_dependency():
    """DuckDB 1.x needs pytz to fetch TIMESTAMPTZ values; a clean `pip install lake-sift` must
    bring it (repro: Python 3.10 venv with DuckDB 1.5.6 and no pytz ->
    test_timestamptz_values_are_reported_in_utc failed with "Required module 'pytz'")."""
    import pathlib
    import re

    text = (pathlib.Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    block = re.search(r"^dependencies = \[(.*?)^\]", text, re.S | re.M).group(1)
    names = {re.match(r'\s*"([A-Za-z0-9_.-]+)', line).group(1).lower()
             for line in block.splitlines() if line.strip().startswith('"')}
    assert "pytz" in names
