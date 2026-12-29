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

"""Decide whether DuckDB can read an Iceberg snapshot's data files itself.

PyIceberg plans the scan and lists the files. When every file holds exactly the table's
columns, DuckDB reads them as it reads any Parquet file: only what a query needs, in every
thread, without a copy of the table. Everything PyIceberg does beyond that (delete files,
columns matched by field id, name mappings, default and partition values, remote storage) stays
with PyIceberg: `examine` then says why, and the caller reads through it.
"""

from __future__ import annotations

import os
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Sequence

from lakesift._sql import quote_identifier as _q
from lakesift.sources._exact import exact_schema

if TYPE_CHECKING:
    import duckdb

# Iceberg types whose Parquet form DuckDB and PyIceberg read to the same value. Others (uuid,
# fixed, time, nanosecond timestamps, nested types) go through PyIceberg.
_PLAIN = re.compile(r"boolean|int|long|float|double|date|string|binary|timestamp|timestamptz"
                    r"|decimal\(\d+, ?\d+\)")


@dataclass
class Plan:
    """What `examine` found. ``why`` is None when DuckDB can read ``files`` itself."""

    why: str | None
    tasks: list | None = None  # PyIceberg's plan, to read through it without planning again
    files: tuple[str, ...] = ()
    # Size and modification time of each file, taken before its footer was read.
    stats: tuple = ()
    # One file for each distinct Parquet schema among them.
    samples: tuple[str, ...] = ()


def file_stats(files: Sequence[str]) -> list[list]:
    out: list[list] = []
    for f in files:
        try:
            st = os.stat(f)
            out.append([f, st.st_size, st.st_mtime_ns])
        except OSError:
            out.append([f, None, None])
    return out


def _local_path(location: str) -> str | None:
    """The local path PyIceberg opens for ``location``, or None."""
    from pyiceberg.io.pyarrow import PyArrowFileIO

    scheme, _, path = PyArrowFileIO.parse_location(location)
    if scheme != "file":
        return None
    if os.name == "nt":
        path = re.sub(r"^/(?=[A-Za-z]:)", "", path).replace("\\", "/")
    return path


def examine(scan: Any, location: str) -> Plan:
    """Look at the files of ``scan`` (every column, no row filter) of the table at
    ``location``. Reads the manifests and each file's footer, no rows."""
    from pyiceberg.io.pyarrow import PyArrowFileIO

    if type(scan.io) is not PyArrowFileIO or _local_path(location) is None:
        return Plan("the table is not on a local disk")
    schema = scan.projection()
    other = sorted({re.split(r"[\[(<]", str(f.field_type))[0]
                    for f in schema.fields if not _PLAIN.fullmatch(str(f.field_type))})
    if other:
        return Plan(f"the table has columns of type {', '.join(other)}")
    if len({f.name.lower() for f in schema.fields}) != len(schema.fields):
        return Plan("the table has column names that differ only in case")

    tasks = list(scan.plan_files())  # an equality delete file raises here
    if not tasks:
        return Plan("the table has no data files", tasks)
    if any(t.delete_files for t in tasks):
        return Plan("the table has delete files", tasks)
    if any(getattr(t.file.file_format, "value", t.file.file_format) != "PARQUET" for t in tasks):
        return Plan("a data file is not Parquet", tasks)
    files = [_local_path(t.file.file_path) for t in tasks]
    if any(f is None for f in files):
        return Plan("a data file is not on a local disk", tasks)
    if any(set(f) & set("*?[\\") for f in files):
        return Plan("a data file's path has a character DuckDB reads as a pattern", tasks)
    if len(set(files)) != len(files):
        return Plan("a data file is listed twice", tasks)
    stats = file_stats(files)
    if any(None in s for s in stats):
        return Plan("a data file is missing", tasks)

    samples = _samples(files, schema)
    if samples is None:
        return Plan("a data file's columns are not the table's current columns", tasks)
    return Plan(None, tasks, tuple(files), tuple(map(tuple, stats)), samples)


def _samples(files: list[str], schema: Any) -> tuple[str, ...] | None:
    """One file per distinct Parquet schema, or None when a file's columns are not ``schema``'s:
    the same field ids, names and types in the same order, and no NULL where ``schema`` forbids
    one. (Spark marks a column that had no NULL as required in the file; that is fine.)"""
    import pyarrow.parquet as pq
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    def columns(arrow: Any, ids: Any) -> list[tuple]:
        # Arrow's 32-bit and 64-bit offset strings are one Parquet type.
        return [(i, f.name, str(f.type).replace("large_", "")) for i, f in zip(ids, arrow)]

    table = schema_to_pyarrow(schema)
    want = columns(table, [str(f.field_id).encode() for f in schema.fields])

    def footer(path: str) -> Any:
        found = pq.read_metadata(path).schema
        arrow = found.to_arrow_schema()
        ids = [(f.metadata or {}).get(b"PARQUET:field_id") for f in arrow]
        if columns(arrow, ids) != want or any(f.nullable > t.nullable for f, t in zip(arrow, table)):
            return None
        return found

    distinct: list[tuple[str, Any]] = []
    with ThreadPoolExecutor(min(8, len(files))) as pool:
        for path, found in zip(files, pool.map(footer, files)):
            if found is None:
                return None
            if not any(found.equals(seen) for _, seen in distinct):
                distinct.append((path, found))
    return tuple(path for path, _ in distinct)


def relation(con: "duckdb.DuckDBPyConnection", plan: Plan,
             projected: Any) -> "duckdb.DuckDBPyRelation | None":
    """The rows of ``plan.files`` with the columns of ``projected``, read when queried. None
    when DuckDB gives a file's columns other types than it gives PyIceberg's rows."""
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    names = [f.name for f in projected.fields]
    if not names:
        return None
    like = con.from_arrow(exact_schema(schema_to_pyarrow(projected)).empty_table())
    want = [str(t) for t in like.types]

    def read(files: Sequence[str]) -> "duckdb.DuckDBPyRelation":
        # Written into the SQL: DuckDB 1.5 runs a query with bound parameters at once.
        # Without hive_partitioning=false a directory named p=x would give a column p. For
        # can_have_nan see ParquetSource: DuckDB 2.0 would skip rows whose key is NaN.
        paths = ", ".join("'" + f.replace("'", "''") + "'" for f in files)
        return con.from_query(f"SELECT {', '.join(map(_q, names))} "
                              f"FROM read_parquet([{paths}], hive_partitioning=false, can_have_nan=true)")

    for sample in plan.samples:
        rel = read([sample])
        if rel.columns != names or [str(t) for t in rel.types] != want:
            return None
    return read(plan.files)
