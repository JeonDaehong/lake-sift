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

"""CLI behavior — the exit-code convention (0/1/2) and flags."""

from __future__ import annotations

import json
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from lakesift import __version__
from lakesift.cli import _source, app
from lakesift.core import DiffError
from lakesift.sources.delta import DeltaSource
from lakesift.sources.parquet import ParquetSource

runner = CliRunner()
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _plain(text: str) -> str:
    """Output without colour codes (FORCE_COLOR makes rich colour numbers and names)."""
    return _ANSI.sub("", text)


def _write(path, rows: dict):
    pq.write_table(pa.table(rows), path)
    return str(path)


def test_exit_0_when_identical(tmp_path):
    data = {"id": [1, 2], "v": ["a", "b"]}
    a = _write(tmp_path / "a.parquet", data)
    b = _write(tmp_path / "b.parquet", data)
    r = runner.invoke(app, [a, b, "-k", "id"])
    assert r.exit_code == 0


def test_exit_1_when_diff(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["b"]})
    r = runner.invoke(app, [a, b, "-k", "id"])
    assert r.exit_code == 1


def test_exit_2_when_missing_key_option(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b])  # no --key
    assert r.exit_code == 2


def test_exit_2_when_bad_key(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b, "-k", "nope"])
    assert r.exit_code == 2


def test_exit_2_when_file_missing(tmp_path):
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [str(tmp_path / "nope.parquet"), b, "-k", "id"])
    assert r.exit_code == 2


def test_version_flag(tmp_path):
    r = runner.invoke(app, ["--version"])
    assert r.exit_code == 0
    assert __version__ in r.stdout


def test_json_output_is_valid(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1, 2], "v": ["a", "b"]})
    b = _write(tmp_path / "b.parquet", {"id": [2, 3], "v": ["b", "c"]})
    r = runner.invoke(app, [a, b, "-k", "id", "--json"])
    assert r.exit_code == 1
    payload = json.loads(r.stdout)
    assert payload["summary"]["added"] == 1
    assert payload["summary"]["removed"] == 1


def test_tolerance_flag(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": [1.00]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": [1.02]})
    # within tol 0.1 -> identical (exit 0)
    assert runner.invoke(app, [a, b, "-k", "id", "-t", "0.1"]).exit_code == 0
    # without tol -> changed (exit 1)
    assert runner.invoke(app, [a, b, "-k", "id"]).exit_code == 1


def test_ignore_case_flag(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["A"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    assert runner.invoke(app, [a, b, "-k", "id", "-i"]).exit_code == 0
    assert runner.invoke(app, [a, b, "-k", "id"]).exit_code == 1


def test_sample_limits_human_output(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1, 2, 3], "v": ["a", "b", "c"]})
    b = _write(tmp_path / "b.parquet", {"id": [1, 2, 3], "v": ["A", "B", "C"]})
    r = runner.invoke(app, [a, b, "-k", "id", "-n", "1"])
    assert r.exit_code == 1
    assert "+2 more" in _plain(r.stdout)  # only 1 of 3 shown, the rest truncated


def test_negative_sample_and_top_rejected(tmp_path):
    # a negative --sample/--top is a usage error (a negative limit produced a bogus
    # "+N more" count); reject it up front with exit code 2.
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["b"]})
    assert runner.invoke(app, [a, b, "-k", "id", "-n", "-3"]).exit_code == 2
    assert runner.invoke(app, [a, b, "-k", "id", "--top", "-1"]).exit_code == 2


def test_top_columns_shown_and_toggle(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1, 2], "a": ["x", "x"], "b": ["p", "q"]})
    b = _write(tmp_path / "b.parquet", {"id": [1, 2], "a": ["X", "Y"], "b": ["p", "q"]})
    r = runner.invoke(app, [a, b, "-k", "id"])
    out = _plain(r.stdout)
    assert "top changed columns" in out and "a (2)" in out
    # turning it off with --top 0 hides it
    r0 = runner.invoke(app, [a, b, "-k", "id", "--top", "0"])
    assert "top changed columns" not in _plain(r0.stdout)


def test_unknown_columns_exit_2(tmp_path):
    # a --columns typo must error (exit 2), not silently report "identical" (exit 0)
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b, "-k", "id", "-c", "nope"])
    assert r.exit_code == 2


def test_columns_filter(tmp_path):
    # only b changes, but --columns a compares only a -> treated as identical (exit 0)
    a = _write(tmp_path / "a.parquet", {"id": [1], "a": ["x"], "b": ["p"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "a": ["x"], "b": ["q"]})
    assert runner.invoke(app, [a, b, "-k", "id", "-c", "a"]).exit_code == 0
    assert runner.invoke(app, [a, b, "-k", "id"]).exit_code == 1


# --- source spec parsing (_source) -------------------------------------------


def test_source_defaults_to_parquet():
    src = _source("data/a.parquet")
    assert isinstance(src, ParquetSource) and src.path == "data/a.parquet"


def _patch_from_catalog(monkeypatch, captured):
    def fake_from_catalog(catalog, identifier, *, snapshot_id=None, ref=None, parent=False):
        captured.update(
            catalog=catalog, identifier=identifier, snapshot_id=snapshot_id, ref=ref, parent=parent
        )
        return object()  # validate the args without an actual catalog connection

    monkeypatch.setattr(
        "lakesift.cli.IcebergSource.from_catalog", staticmethod(fake_from_catalog)
    )


def test_source_iceberg_parses_catalog_identifier_and_snapshot(monkeypatch):
    captured = {}
    _patch_from_catalog(monkeypatch, captured)

    _source("iceberg:prod/sales.orders@123")
    assert captured == {
        "catalog": "prod",
        "identifier": "sales.orders",
        "snapshot_id": 123,
        "ref": None,
        "parent": False,
    }

    _source("iceberg:prod/sales.orders")  # snapshot/ref omitted -> both None
    assert captured["snapshot_id"] is None and captured["ref"] is None and captured["parent"] is False


def test_source_iceberg_parses_branch_or_tag_ref(monkeypatch):
    # a non-integer after '@' is a branch/tag name (Write-Audit-Publish workflow)
    captured = {}
    _patch_from_catalog(monkeypatch, captured)

    _source("iceberg:prod/sales.orders@staging")
    assert captured["ref"] == "staging" and captured["snapshot_id"] is None


def test_source_iceberg_parses_parent_marker(monkeypatch):
    # a trailing '^' means "the parent of that snapshot" (isolate a single commit)
    captured = {}
    _patch_from_catalog(monkeypatch, captured)

    _source("iceberg:prod/sales.orders@^")  # bare '^' -> parent of the current snapshot
    assert captured["parent"] is True
    assert captured["snapshot_id"] is None and captured["ref"] is None

    _source("iceberg:prod/sales.orders@1042^")  # parent of an explicit snapshot id
    assert captured["parent"] is True and captured["snapshot_id"] == 1042 and captured["ref"] is None

    _source("iceberg:prod/sales.orders@main^")  # parent of a branch head
    assert captured["parent"] is True and captured["ref"] == "main" and captured["snapshot_id"] is None


def test_source_iceberg_bad_format_raises():
    with pytest.raises(DiffError):
        _source("iceberg:no-slash")  # no catalog/identifier separator


def test_source_iceberg_empty_ref_raises():
    with pytest.raises(DiffError):
        _source("iceberg:prod/sales.orders@")


def test_source_delta_parses_path_and_version():
    src = _source("delta:/data/my_table@5")
    assert isinstance(src, DeltaSource)
    assert src.table == "/data/my_table" and src.version == 5

    src2 = _source("delta:s3://bucket/t")  # version omitted -> None, URI preserved
    assert isinstance(src2, DeltaSource)
    assert src2.table == "s3://bucket/t" and src2.version is None


def test_source_delta_non_integer_version_raises():
    with pytest.raises(DiffError):
        _source("delta:/data/my_table@latest")


def test_source_delta_empty_path_raises():
    with pytest.raises(DiffError):
        _source("delta:@5")


def test_source_delta_empty_version_raises():
    # a trailing '@' with no version is a usage error, not int('') blowing up
    with pytest.raises(DiffError, match="after '@' is empty"):
        _source("delta:/data/my_table@")


# --- sql: schema-prediction source (--upstream) ------------------------------


def test_parse_upstreams_and_bad_forms():
    from lakesift.cli import _parse_upstreams

    assert _parse_upstreams(["orders=o.parquet", "c = iceberg:p/n.t"]) == {
        "orders": "o.parquet",
        "c": "iceberg:p/n.t",
    }
    assert _parse_upstreams(None) == {}
    for bad in ["noequals", "=nope", "name="]:
        with pytest.raises(DiffError, match="NAME=SOURCE"):
            _parse_upstreams([bad])


def test_sql_source_needs_upstream_and_path():
    with pytest.raises(DiffError, match="upstream"):
        _source("sql:model.sql")  # no upstreams supplied
    with pytest.raises(DiffError, match="sql:"):
        _source("sql:", upstreams={"orders": "o.parquet"})  # empty path


def test_sql_source_missing_file_raises(tmp_path):
    with pytest.raises(DiffError, match="cannot read"):
        _source(f"sql:{tmp_path / 'nope.sql'}", upstreams={"orders": "o.parquet"})


def test_cli_sql_schema_prediction_end_to_end(tmp_path):
    # the model drops `discount` -> current vs predicted schema differs (exit 1)
    orders = _write(tmp_path / "orders.parquet", {"id": [1], "amount": [1], "discount": [0.1]})
    model = tmp_path / "model.sql"
    model.write_text("SELECT id, amount FROM orders", encoding="utf-8")
    r = runner.invoke(app, [orders, f"sql:{model}", "--schema-only", "-u", f"orders={orders}"])
    assert r.exit_code == 1
    assert "discount" in r.stdout


def test_cli_structural_only_ignores_type_change(tmp_path):
    orders = _write(tmp_path / "orders.parquet", {"id": [1], "amount": pa.array([1], pa.int32())})
    model = tmp_path / "m.sql"
    model.write_text("SELECT id, CAST(amount AS DOUBLE) AS amount FROM orders", encoding="utf-8")
    base = [orders, f"sql:{model}", "--schema-only", "-u", f"orders={orders}"]
    assert runner.invoke(app, base).exit_code == 1  # type change detected
    # structurally the columns are identical -> --structural-only clears it (exit 0)
    assert runner.invoke(app, base + ["--structural-only"]).exit_code == 0


def test_preview_rejects_a_non_metadata_source(tmp_path):
    """--preview needs a source that can describe its data files; Parquet cannot."""
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b, "--preview", "-k", "id"])
    assert r.exit_code == 2
    assert "data files" in r.stderr


def test_preview_does_not_require_a_key(tmp_path):
    """--key is optional under --preview (it only unlocks the key-range proofs), so the
    run must fail on the source, not on a missing key."""
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b, "--preview"])
    assert r.exit_code == 2
    assert "--key is required" not in r.stderr


def test_preview_and_schema_only_are_exclusive(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["a"]})
    r = runner.invoke(app, [a, b, "--preview", "--schema-only"])
    assert r.exit_code == 2
    assert "cannot be combined" in r.stderr


# --- an interrupted run is an error, never "differences" -----------------------------------
# Before: Ctrl-C was left to click/typer, which exit 1 ("differences") or 130 depending on
# their versions. A run that did not finish must exit 2.


@pytest.mark.parametrize("extra", [[], ["--preview"], ["--schema-only"]])
def test_interrupt_exits_2(monkeypatch, extra):
    import lakesift.cli as cli
    from typer.testing import CliRunner

    def interrupted(*a, **k):
        raise KeyboardInterrupt

    for name in ("diff", "preview_diff", "schema_diff", "_source"):
        monkeypatch.setattr(cli, name, interrupted)
    r = CliRunner().invoke(cli.app, ["a.parquet", "b.parquet", "-k", "id", *extra])
    assert r.exit_code == 2


def _run_cp949(*args):
    import os
    import subprocess
    import sys

    env = {**os.environ, "PYTHONIOENCODING": "cp949"}
    code = "import sys; from lakesift.cli import main_entry; sys.argv[0] = 'lake-sift'; main_entry()"
    return subprocess.run(
        [sys.executable, "-c", code, *args], env=env, capture_output=True, timeout=120
    )


def test_help_works_on_a_cp949_console():
    r = _run_cp949("--help")
    assert r.returncode == 0, r.stderr.decode("cp949", "replace")
    assert b"Usage" in r.stdout


def test_values_the_console_cannot_encode_do_not_crash(tmp_path):
    a = _write(tmp_path / "a.parquet", {"id": [1], "v": ["a"]})
    b = _write(tmp_path / "b.parquet", {"id": [1], "v": ["\u2014\U0001F600"]})
    r = _run_cp949(a, b, "-k", "id", "--show-values")
    assert r.returncode == 1, r.stderr.decode("cp949", "replace")
    assert b"\\u2014" in r.stdout


def test_no_progress_bar_on_stdout():
    """DuckDB turns it on where `__main__` is not a file, as here, and prints it to stdout."""
    import subprocess
    import sys

    code = ("import duckdb\nfrom lakesift import core\nfrom lakesift.engine import bucket\n"
            "q = \"SELECT current_setting('enable_progress_bar')\"\n"
            "print(*(c.execute(q).fetchone()[0] for c in (duckdb.connect(), core.connect(), bucket._store())))")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.stdout.split() == ["True", "False", "False"], r.stderr
