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

"""`--engine bucket` against `--engine sql` through the CLI: same report, same JSON (apart from
its "engine" field), same exit code, on random synthetic tables.

The tables reuse the awkward values of test_three_way_oracle (2**53 neighbours against doubles,
UBIGINT above 2**63, decimals against floats, -0.0, NaN, NULL, NFC/NFD, microseconds against
nanoseconds, ...), written to Parquet. Options are drawn per seed: tolerance, ignore-case,
--columns/--exclude, duplicate and NULL keys, and the bucket size, so that both the
differing-buckets path and the every-row path run. LAKESIFT_ENGINE_CLI_SEEDS sets the count.
"""

from __future__ import annotations

import json
import os
import random
import re

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift.cli import app

from test_three_way_oracle import COLUMNS, KEYS, _sql, _tables

SEEDS = int(os.environ.get("LAKESIFT_ENGINE_CLI_SEEDS", "40"))
runner = CliRunner()
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _parquet(path, sql: str) -> str:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


def _run(args, engine):
    r = runner.invoke(app, [*args, "--engine", engine])
    return r.exit_code, _ANSI.sub("", r.stdout), _ANSI.sub("", r.stderr)


def _norm_json(text: str):
    j = json.loads(text)
    j.pop("engine")
    for k in ("added", "removed", "changed_cells", "schema_changes"):
        j[k] = sorted(json.dumps(x, sort_keys=True) for x in j[k])
    return j


def _norm_text(text: str):
    return sorted(text.splitlines())


def _case(seed: int, tmp_path):
    rng = random.Random(seed)
    keys, cols, left, right = _tables(seed)
    lkt, rkt = keys
    if rng.random() < 0.15 and left:  # a duplicate key (exact copy or a changed copy)
        left = left + [dict(rng.choice(left))]
    if rng.random() < 0.1 and right:  # a NULL key
        right = right + [dict(right[0], k=None)]
    lp = _parquet(tmp_path / "l.parquet", _sql(left, cols, lkt, 0))
    rp = _parquet(tmp_path / "r.parquet", _sql(right, cols, rkt, 1))
    args = [lp, rp, "-k", "k"]
    if rng.random() < 0.3:
        args += ["--tolerance", repr(rng.choice([0.0, 0.5, 1e-9, 2.0]))]
    if rng.random() < 0.2:
        args += ["--ignore-case"]
    if rng.random() < 0.3:
        args += ["--allow-duplicates"]
    if cols and rng.random() < 0.2:
        args += ["--exclude", rng.choice(cols)]
    elif cols and rng.random() < 0.2:
        args += ["--columns", ",".join(rng.sample(cols, rng.randint(1, len(cols))))]
    return args, rng.choice([1, 2, 3, 5, 2000])


@pytest.mark.parametrize("seed", range(SEEDS))
def test_bucket_engine_matches_sql_engine(seed, tmp_path, monkeypatch):
    args, bucket_rows = _case(seed, tmp_path)
    monkeypatch.setattr(core, "_BUCKET_ROWS", bucket_rows)
    for fmt in (["--json", "--show-values"], ["--json"], [], ["--markdown", "--show-values"]):
        sql = _run(args + fmt, "sql")
        bucket = _run(args + fmt, "bucket")
        assert bucket[0] == sql[0], (fmt, sql, bucket)
        if sql[0] == 2:
            assert "error" in bucket[2] and "error" in sql[2]
            continue
        if "--json" in fmt:
            assert _norm_json(bucket[1]) == _norm_json(sql[1]), fmt
            engine = json.loads(bucket[1])["engine"]
            assert engine["requested"] == "bucket" and engine["used"] in ("bucket", "sql")
        else:
            assert _norm_text(bucket[1]) == _norm_text(sql[1]), fmt


def _write(tmp_path, name, sql):
    return _parquet(tmp_path / name, sql)


def test_few_changes_compare_only_the_differing_buckets(tmp_path, monkeypatch):
    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    lp = _write(tmp_path, "l.parquet", "SELECT i AS id, i * 2 AS v FROM range(1000) t(i)")
    rp = _write(tmp_path, "r.parquet", "SELECT i AS id, CASE WHEN i = 17 THEN -1 ELSE i * 2 END "
                "AS v FROM range(1, 1001) t(i)")
    code, out, err = _run([lp, rp, "-k", "id", "--json", "--show-values"], "bucket")
    assert code == 1
    j = json.loads(out)
    assert j["engine"]["used"] == "bucket" and j["engine"]["rows_compared"] == "differing buckets"
    assert 0 < j["engine"]["differing_buckets"] <= 3
    assert j["summary"] == {"added": 1, "removed": 1, "changed": 1, "changed_cells": 1,
                            "schema_changes": 0}
    assert "engine: bucket" in err


def test_same_values_of_different_types_differ_in_no_bucket(tmp_path, monkeypatch):
    """Equal values stored as different types (BIGINT vs DOUBLE, UBIGINT above 2**63 as the
    key, DECIMAL vs DOUBLE) must checksum alike: otherwise every bucket differs and every row is
    fetched."""
    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    base = "SELECT CAST(9223372036854775808 + i AS UBIGINT) AS id, "
    lp = _write(tmp_path, "l.parquet", base + "i AS a, CAST(i / 4 AS DECIMAL(10,2)) AS b "
                "FROM range(500) t(i)")
    rp = _write(tmp_path, "r.parquet", base + "CAST(i AS DOUBLE) AS a, CAST(i AS DOUBLE) / 4 AS b "
                "FROM range(500) t(i)")
    code, out, _ = _run([lp, rp, "-k", "id", "--json"], "bucket")
    j = json.loads(out)
    assert code == 1 and j["summary"] == {"added": 0, "removed": 0, "changed": 0,
                                          "changed_cells": 0, "schema_changes": 2}, j
    assert j["engine"]["used"] == "bucket" and j["engine"]["differing_buckets"] == 0
    assert j["engine"]["buckets"] > 1


@pytest.mark.parametrize("left_sql, right_sql, why", [
    ("SELECT 1 AS id, TIME '10:00:00' AS t", "SELECT 1 AS id, TIME '10:00:01' AS t", "TIME"),
    ("SELECT 1 AS id, [1, 2] AS l", "SELECT 1 AS id, [1, 3] AS l", "LIST"),
    ("SELECT 1 AS id, 'a' AS s", "SELECT 1 AS id, 1 AS s", "text"),
])
def test_what_the_bucket_engine_cannot_fingerprint_goes_to_the_sql_engine(
        tmp_path, left_sql, right_sql, why):
    lp, rp = _write(tmp_path, "l.parquet", left_sql), _write(tmp_path, "r.parquet", right_sql)
    sql = _run([lp, rp, "-k", "id", "--json", "--show-values"], "sql")
    bucket = _run([lp, rp, "-k", "id", "--json", "--show-values"], "bucket")
    assert bucket[0] == sql[0] == 1
    assert _norm_json(bucket[1]) == _norm_json(sql[1])
    engine = json.loads(bucket[1])["engine"]
    assert engine["used"] == "sql" and engine["reason"], engine
    assert "engine: sql" in bucket[2]


def test_keys_of_different_kinds_are_an_error_in_both(tmp_path):
    lp = _write(tmp_path, "l.parquet", "SELECT '1' AS id, 1 AS v")
    rp = _write(tmp_path, "r.parquet", "SELECT 1 AS id, 1 AS v")
    for engine in ("sql", "bucket"):
        code, _, err = _run([lp, rp, "-k", "id"], engine)
        assert code == 2 and "incompatible types" in err


@pytest.mark.parametrize("bad", ["null key", "duplicate"])
def test_key_problems_outside_differing_buckets_are_caught(tmp_path, monkeypatch, bad):
    """The bucket scan counts NULL and duplicate keys over every row: a bad key in a bucket that
    matches on both sides still stops the run, as with the sql engine."""
    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    extra = "SELECT NULL, 0" if bad == "null key" else "SELECT 5, 10"
    sql = f"SELECT * FROM (SELECT i AS id, i * 2 AS v FROM range(300) t(i) UNION ALL {extra})"
    lp, rp = _write(tmp_path, "l.parquet", sql), _write(tmp_path, "r.parquet", sql)
    for engine in ("sql", "bucket"):
        code, out, err = _run([lp, rp, "-k", "id"], engine)
        assert code == 2, (engine, out, err)
    for engine in ("sql", "bucket"):
        code, _, _ = _run([lp, rp, "-k", "id", "--allow-duplicates"], engine)
        assert code == (2 if bad == "null key" else 0)


def test_a_damaged_file_is_an_error_in_both(tmp_path):
    lp = _write(tmp_path, "l.parquet", "SELECT i AS id, i AS v FROM range(5000) t(i)")
    rp = _write(tmp_path, "r.parquet", "SELECT i AS id, i AS v FROM range(5000) t(i)")
    data = open(rp, "rb").read()
    with open(rp, "wb") as f:
        f.write(data[: len(data) // 2])
    for engine in ("sql", "bucket"):
        code, _, err = _run([lp, rp, "-k", "id"], engine)
        assert code == 2 and "error" in err, engine


@pytest.mark.parametrize("trouble", ["full", "not a directory"])
def test_a_spill_directory_that_fails_is_an_error_in_both(tmp_path, monkeypatch, trouble):
    """Out of temp space, or a temp path that is not a directory, while joining: an error (2),
    never a partial "identical"."""
    lp = _write(tmp_path, "l.parquet", "SELECT i AS id, repeat('x', 200) || i AS v FROM range(300000) t(i)")
    rp = _write(tmp_path, "r.parquet", "SELECT i AS id, repeat('y', 200) || i AS v FROM range(300000) t(i)")
    real = core.connect

    def tiny(memory_limit=None):
        con = real("32MB")
        if trouble == "full":
            con.execute("SET GLOBAL max_temp_directory_size = '1MB'")
        else:
            blocker = tmp_path / "spill"
            blocker.write_text("not a directory")
            con.execute("SET GLOBAL temp_directory = ?", [str(blocker / "sub")])
        return con

    monkeypatch.setattr(core, "connect", tiny)
    for engine in ("sql", "bucket"):
        code, _, err = _run([lp, rp, "-k", "id", "--json"], engine)
        assert code == 2 and "error" in err, (engine, code, err)


def test_a_file_rewritten_during_the_comparison_is_an_error(tmp_path, monkeypatch):
    lp = _write(tmp_path, "l.parquet", "SELECT i AS id, i AS v FROM range(100) t(i)")
    rp = _write(tmp_path, "r.parquet", "SELECT i AS id, i AS v FROM range(100) t(i)")
    real = core._bucket_prefilter

    def rewrite_then_filter(con, *a, **k):
        out = real(con, *a, **k)
        _write(tmp_path, "r2.parquet", "SELECT i AS id, i + 1 AS v FROM range(100) t(i)")
        os.replace(tmp_path / "r2.parquet", rp)
        return out

    monkeypatch.setattr(core, "_bucket_prefilter", rewrite_then_filter)
    code, _, err = _run([lp, rp, "-k", "id"], "bucket")
    assert code == 2 and "changed while it was being compared" in err


def test_an_unknown_engine_is_an_error(tmp_path):
    lp = _write(tmp_path, "l.parquet", "SELECT 1 AS id")
    code, _, err = _run([lp, lp, "-k", "id"], "fast")
    assert code == 2 and "engine must be one of" in err


def test_columns_table_lists_every_type_pair():
    """Guard: the random case table still covers mixed-type pairs and a UBIGINT key."""
    assert any(lt != rt for lt, rt, _, _ in COLUMNS.values())
    assert any(k[0] == "UBIGINT" for k in KEYS)


@pytest.mark.parametrize("lexpr, rexpr", [
    ("CAST(i AS INTEGER)", "CAST(i AS BIGINT)"),
    ("CAST(DATE '2024-01-01' + CAST(i AS INTEGER) AS DATE)",
     "CAST(DATE '2024-01-01' + CAST(i AS INTEGER) AS TIMESTAMP)"),
    ("make_timestamp(CAST(i * 1000 AS BIGINT))", "make_timestamp_ns(CAST(i * 1000000 AS BIGINT))"),
    ("CAST(CAST(i AS DOUBLE) / 8 AS FLOAT)", "CAST(i AS DOUBLE) / 8"),
    ("CAST(i AS HUGEINT) * 1000000000000", "CAST(i AS BIGINT) * 1000000000000"),
])
def test_equal_values_of_other_type_pairs_differ_in_no_bucket(tmp_path, monkeypatch, lexpr, rexpr):
    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    lp = _write(tmp_path, "l.parquet", f"SELECT i AS id, {lexpr} AS v FROM range(300) t(i)")
    rp = _write(tmp_path, "r.parquet", f"SELECT i AS id, {rexpr} AS v FROM range(300) t(i)")
    code, out, _ = _run([lp, rp, "-k", "id", "--json"], "bucket")
    j = json.loads(out)
    assert j["summary"]["changed_cells"] == 0 and code in (0, 1), j
    assert j["engine"]["used"] == "bucket" and j["engine"]["differing_buckets"] == 0, j["engine"]


def test_delta_tables_give_the_same_report(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    import pyarrow as pa
    from deltalake import write_deltalake

    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    n = 400
    write_deltalake(str(tmp_path / "a"), pa.table({"id": pa.array(range(n), pa.int64()),
                                                   "v": [f"x{i}" for i in range(n)]}))
    write_deltalake(str(tmp_path / "b"), pa.table({"id": pa.array(range(1, n + 1), pa.int64()),
                                                   "v": [f"x{i}" if i != 9 else "y" for i in range(1, n + 1)]}))
    args = [f"delta:{tmp_path / 'a'}", f"delta:{tmp_path / 'b'}", "-k", "id", "--json", "--show-values"]
    sql, bucket = _run(args, "sql"), _run(args, "bucket")
    assert sql[0] == bucket[0] == 1
    assert _norm_json(sql[1]) == _norm_json(bucket[1])
    assert json.loads(bucket[1])["engine"]["rows_compared"] == "differing buckets"


def test_iceberg_tables_give_the_same_result(tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg")
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    from lakesift import IcebergSource, diff

    monkeypatch.setattr(core, "_BUCKET_ROWS", 10)
    (tmp_path / "wh").mkdir()
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'cat.db'}",
                     warehouse="file://" + str(tmp_path / "wh").replace("\\", "/"))
    cat.create_namespace("ns")
    n = 400
    a = cat.create_table("ns.a", schema=pa.schema([("id", pa.int64()), ("v", pa.string())]))
    a.append(pa.table({"id": pa.array(range(n), pa.int64()), "v": [f"x{i}" for i in range(n)]}))
    b = cat.create_table("ns.b", schema=pa.schema([("id", pa.int64()), ("v", pa.string())]))
    b.append(pa.table({"id": pa.array(range(1, n + 1), pa.int64()),
                       "v": [f"x{i}" if i != 9 else "y" for i in range(1, n + 1)]}))
    out = {}
    for engine in ("sql", "bucket"):
        with diff(IcebergSource(a), IcebergSource(b), key=["id"], engine=engine) as r:
            out[engine] = _norm_json(r.to_json(show_values=True))
            info = r.engine
    assert out["sql"] == out["bucket"]
    assert info["used"] == "bucket" and info["rows_compared"] == "differing buckets"
