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

"""Iceberg and Delta tables written by Spark, read by lake-sift, against Spark's own read.

Random synthetic histories: inserts, deletes, updates and merges (merge-on-read, so position
delete files, and deletion vectors on Iceberg v3 and on Delta), renamed, added, dropped and
widened columns, partitions, and every snapshot or version. For each one lake-sift must give
Spark's rows, or refuse with an error; it must never give fewer or other rows.

Skipped without pyspark, so always skipped in CI, which does not install it: run it by hand.
Needs Java and the Iceberg and Delta Spark packages (fetched from
Maven on first use). LAKESIFT_SPARK_SEEDS sets the number of histories per format.
LAKESIFT_SPARK_REPORT names a file that gets one JSON line per read, including whether the
whole-table read used before streaming gave the same rows.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import sys
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

pyspark = pytest.importorskip("pyspark")

from lakesift.sources._exact import exact_table  # noqa: E402

SEEDS = int(os.environ.get("LAKESIFT_SPARK_SEEDS", "4"))
REPORT = os.environ.get("LAKESIFT_SPARK_REPORT")
ICEBERG_PKG = os.environ.get(
    "LAKESIFT_ICEBERG_SPARK", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2"
)
DELTA_PKG = os.environ.get("LAKESIFT_DELTA_SPARK", "io.delta:delta-spark_2.12:3.3.2")

TYPES = {"short": "smallint", "int": "int", "long": "bigint", "float": "float", "double": "double",
         "str": "string", "dec": "decimal(10,2)", "date": "date"}
WIDEN = {"int": "long", "float": "double"}  # Iceberg
DELTA_WIDEN = {"short": "int"}  # what Delta 3.3 type widening allows of these


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers on this interpreter
    wh = tmp_path_factory.mktemp("wh")
    s = (
        SparkSession.builder.master("local[2]")
        .appName("lake-sift-check")
        .config("spark.jars.packages", f"{ICEBERG_PKG},{DELTA_PKG}")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(wh))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s, wh
    s.stop()


def _value(rng: random.Random, kind: str):
    if rng.random() < 0.15:
        return None
    if kind in ("short", "int", "long"):
        return rng.randint(-50, 50)
    if kind in ("float", "double"):
        return rng.choice([0.5, -0.0, 1.25, 3.0, -7.5])
    if kind == "str":
        return rng.choice(["", "a", "caf\u00e9", "N", "x y"])
    if kind == "dec":
        return rng.choice([Decimal("1.50"), Decimal("-0.01"), Decimal("99999999.99")])
    return rng.choice([dt.date(1500, 1, 1), dt.date(2024, 2, 29), dt.date(1970, 1, 1)])


class History:
    """Columns as Spark sees them now, and the next unused id."""

    def __init__(self, rng: random.Random):
        self.rng = rng
        self.cols = {"a": "int", "f": "float", "s": "str", "d": "dec", "p": "str"}
        self.next_id = 0
        self.n = 0

    def ddl(self) -> str:
        return ", ".join(["id bigint"] + [f"`{c}` {TYPES[k]}" for c, k in self.cols.items()])

    def rows(self, n: int, ids=None) -> list[tuple]:
        if ids is None:
            ids = range(self.next_id, self.next_id + n)
            self.next_id += n
        out = []
        for i in ids:
            row = [i]
            for c, k in self.cols.items():
                row.append(self.rng.choice(["x", "y", "z"]) if c == "p" else _value(self.rng, k))
            out.append(tuple(row))
        return out

    def new_name(self) -> str:
        self.n += 1
        return f"c{self.n}"

    def free(self) -> list[str]:  # columns that may be renamed or dropped
        return [c for c in self.cols if c != "p"]


def _ops(spark, h: History, table: str, *, can_rename: bool, widen: dict, steps: int):
    rng = h.rng

    def frame(rows):
        return spark.createDataFrame(rows, schema=h.ddl())

    def insert(n):
        frame(h.rows(n)).createOrReplaceTempView("src")
        spark.sql(f"INSERT INTO {table} SELECT * FROM src")

    insert(rng.randint(20, 80))
    for _ in range(steps):
        op = rng.choice(["insert", "delete", "delete", "update", "merge", "add", "rename",
                         "drop", "widen"])
        if op == "insert":
            insert(rng.randint(1, 60))
        elif op == "delete":
            k, r = rng.randint(2, 7), rng.randint(0, 1)
            spark.sql(f"DELETE FROM {table} WHERE id % {k} = {r}")
        elif op == "update":
            ints = [c for c, k in h.cols.items() if k in ("short", "int", "long")]
            if ints:
                c = rng.choice(ints)
                spark.sql(f"UPDATE {table} SET `{c}` = coalesce(`{c}`, 0) + 1 "
                          f"WHERE id % {rng.randint(2, 5)} = 0")
        elif op == "merge":
            old = rng.sample(range(h.next_id), min(h.next_id, rng.randint(1, 15)))
            rows = h.rows(0, ids=old) + h.rows(rng.randint(0, 10))
            frame(rows).createOrReplaceTempView("src")
            sets = ", ".join(f"t.`{c}` = s.`{c}`" for c in h.cols)
            spark.sql(
                f"MERGE INTO {table} t USING src s ON t.id = s.id "
                f"WHEN MATCHED AND s.id % 3 = 0 THEN DELETE "
                f"WHEN MATCHED THEN UPDATE SET {sets} "
                f"WHEN NOT MATCHED THEN INSERT *"
            )
        elif op == "add":
            name, kind = h.new_name(), rng.choice(list(TYPES))
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS (`{name}` {TYPES[kind]})")
            h.cols[name] = kind
        elif op == "rename" and can_rename and h.free():
            old, new = rng.choice(h.free()), h.new_name()
            spark.sql(f"ALTER TABLE {table} RENAME COLUMN `{old}` TO `{new}`")
            h.cols = {(new if c == old else c): k for c, k in h.cols.items()}
        elif op == "drop" and can_rename and len(h.free()) > 1:
            c = rng.choice(h.free())
            spark.sql(f"ALTER TABLE {table} DROP COLUMN `{c}`")
            del h.cols[c]
        elif op == "widen" and widen:
            narrow = [c for c, k in h.cols.items() if k in widen and c != "p"]
            if not narrow:  # add a narrow column, with some rows, to widen later
                name, kind = h.new_name(), rng.choice(list(widen))
                spark.sql(f"ALTER TABLE {table} ADD COLUMNS (`{name}` {TYPES[kind]})")
                h.cols[name] = kind
                insert(rng.randint(1, 20))
                narrow = [name]
            c = rng.choice(narrow)
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{c}` TYPE {TYPES[widen[h.cols[c]]]}")
            h.cols[c] = widen[h.cols[c]]


def _canon(rows) -> list[str]:
    return sorted(repr(tuple(r)) for r in rows)


def _from_spark(df) -> tuple[list[str], list[str]]:
    return list(df.columns), _canon(df.collect())


def _from_relation(rel) -> tuple[list[str], list[str]]:
    return list(rel.columns), _canon(rel.fetchall())


def _report(case: dict) -> None:
    if REPORT:
        with open(REPORT, "a", encoding="utf-8") as f:
            f.write(json.dumps(case, default=str) + "\n")


def _check(case: dict, truth, read_new, read_old) -> None:
    """lake-sift's rows equal Spark's, or lake-sift raised. Records how the old read did."""
    try:
        got = read_new()
    except Exception as e:  # an error is allowed (exit 2); silently other rows are not
        case["new"] = f"error: {type(e).__name__}: {str(e)[:200]}"
        got = None
    try:
        old = read_old()
        case["old"] = "same" if old == truth else "differs"
    except Exception as e:
        case["old"] = f"error: {type(e).__name__}: {str(e)[:200]}"
    if got is not None:
        case["new"] = "same" if got == truth else "differs"
    _report(case)
    if got is not None:
        assert got[0] == truth[0], case
        assert got[1] == truth[1], case


@pytest.mark.parametrize("seed", range(SEEDS))
def test_iceberg_written_by_spark(spark, seed):
    from pyiceberg.table import StaticTable

    from lakesift import IcebergSource

    s, wh = spark
    rng = random.Random(seed)
    h = History(rng)
    version = rng.choice([2, 3])
    mode = rng.choice(["merge-on-read", "merge-on-read", "copy-on-write"])
    part = rng.choice(["", "PARTITIONED BY (p)", "PARTITIONED BY (bucket(4, id))"])
    name = f"ice.db.t{seed}"
    s.sql(f"DROP TABLE IF EXISTS {name}")
    s.sql(
        f"CREATE TABLE {name} ({h.ddl()}) USING iceberg {part} TBLPROPERTIES ("
        f"'format-version'='{version}', 'write.delete.mode'='{mode}', "
        f"'write.update.mode'='{mode}', 'write.merge.mode'='{mode}')"
    )
    _ops(s, h, name, can_rename=True, widen=WIDEN, steps=rng.randint(3, 10))

    meta = Path(wh) / "db" / f"t{seed}" / "metadata"
    hint = (meta / "version-hint.text").read_text().strip()
    tbl = StaticTable.from_metadata(str(meta / f"v{hint}.metadata.json"))
    snaps = [None] + [sn.snapshot_id for sn in tbl.metadata.snapshots]
    for sid in snaps:
        src = IcebergSource(tbl, snapshot_id=sid)
        sql = f"SELECT * FROM {name}" + ("" if sid is None else f" VERSION AS OF {sid}")
        truth = _from_spark(s.sql(sql))

        def new(src=src):
            rows = _from_relation(src.to_relation(duckdb.connect()))
            case["read"] = src.read_info  # DuckDB itself, or PyIceberg and why
            return rows

        def old(src=src):
            return _from_relation(duckdb.connect().from_arrow(exact_table(src._scan(("*",)).to_arrow())))

        case = {"format": "iceberg", "seed": seed, "version": version, "mode": mode,
                "part": part, "snapshot": sid}
        _check(case, truth, new, old)


@pytest.mark.parametrize("seed", range(SEEDS))
def test_delta_written_by_spark(spark, seed, tmp_path):
    from deltalake import DeltaTable

    from lakesift import DeltaSource

    s, _ = spark
    rng = random.Random(1000 + seed)
    h = History(rng)
    dv = rng.random() < 0.7
    cm = rng.random() < 0.5
    tw = rng.random() < 0.3
    part = rng.choice(["", "PARTITIONED BY (p)"])
    props = [f"'delta.enableDeletionVectors'='{str(dv).lower()}'"]
    if cm:
        props += ["'delta.columnMapping.mode'='name'"]
    if tw:
        props += ["'delta.enableTypeWidening'='true'"]
    path = (tmp_path / "t").as_posix()
    table = f"delta.`{path}`"
    s.sql(f"CREATE TABLE {table} ({h.ddl()}) USING delta {part} TBLPROPERTIES ({', '.join(props)})")
    _ops(s, h, table, can_rename=cm, widen=DELTA_WIDEN if tw else {}, steps=rng.randint(3, 10))

    last = DeltaTable(path).version()
    for v in [None] + list(range(last + 1)):
        src = DeltaSource(path, version=v)
        reader = s.read.format("delta")
        if v is not None:
            reader = reader.option("versionAsOf", v)
        truth = _from_spark(reader.load(path))

        def new(src=src):
            return _from_relation(src.to_relation(duckdb.connect()))

        def old(v=v):
            t = DeltaTable(path, version=v).to_pyarrow_table()
            return _from_relation(duckdb.connect().from_arrow(exact_table(t)))

        _check({"format": "delta", "seed": seed, "dv": dv, "cm": cm, "tw": tw, "part": part,
                "version": v}, truth, new, old)
