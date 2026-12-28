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

"""Read a table format's rows once, as a stream, into DuckDB's own storage.

Iceberg and Delta rows come from their own libraries (deletes, schema evolution and partition
values applied there), one Arrow batch at a time. The batches go into a DuckDB table, which
DuckDB keeps within its memory limit by spilling to its temp directory, so neither side is held
whole in Python memory. Every later query of the comparison reads that table, so all of them see
the rows of one read of one snapshot.
"""

from __future__ import annotations

import itertools
from typing import TYPE_CHECKING, Any, Iterator

import pyarrow as pa

from lakesift.sources._exact import exact_schema

if TYPE_CHECKING:
    import duckdb

_names = itertools.count()


def new_table_name() -> str:
    return f"__lsr_read_{next(_names)}"


def _cast(batches: Iterator[pa.RecordBatch], target: pa.Schema) -> Iterator[pa.RecordBatch]:
    for b in batches:
        yield from pa.Table.from_batches([b]).cast(target).to_batches()


def load_reader(con: "duckdb.DuckDBPyConnection", reader: Any) -> "duckdb.DuckDBPyRelation":
    """Copy every batch of ``reader`` into a new DuckDB table and return it as a relation.

    ``reader`` is a pyarrow RecordBatchReader or any Arrow stream (such as the arro3 reader
    delta-rs returns). Nanosecond timestamps with a zone are cast batch by batch, as
    `exact_table` does for a whole table."""
    if not isinstance(reader, pa.RecordBatchReader):
        reader = pa.RecordBatchReader.from_stream(reader)
    target = exact_schema(reader.schema)
    if target is not reader.schema:
        reader = pa.RecordBatchReader.from_batches(target, _cast(reader, target))
    name = new_table_name()
    con.from_arrow(reader).create(name)
    return con.table(name)
