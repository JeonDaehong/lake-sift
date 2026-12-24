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

"""Delta Lake source adapter (v0.4) — reads a table via delta-rs.

The core/renderers are unchanged. Takes a delta-rs `DeltaTable`, materializes it to Arrow
-> hands it to DuckDB as a relation. Isomorphic to the Iceberg adapter (the scan loads the
whole table into Arrow — allowed for a single-node tool; narrow large tables ahead of time
with `columns`/`filters`). The diff output itself is still streamed.

deltalake is an optional dependency: `pip install "lake-sift[delta]"`.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Sequence

from lakesift.sources._deps import require
from lakesift.sources._exact import exact_table

if TYPE_CHECKING:
    import duckdb
    from deltalake import DeltaTable


class DeltaSource:
    """Reads a Delta Lake table into a DuckDB relation via delta-rs.

    Open by path/URI (`DeltaSource("/path/to/table")`, `DeltaSource("s3://bucket/t")`),
    or pass an already-loaded `DeltaTable` directly (`DeltaSource(dt)`). Use `version`
    for time travel to a specific version, and `storage_options` to pass credentials for
    remote storage.
    """

    def __init__(
        self,
        table: "DeltaTable | str | os.PathLike[str]",
        *,
        version: int | None = None,
        storage_options: dict[str, str] | None = None,
        columns: Sequence[str] | None = None,
        filters: Any = None,
    ):
        self.table = table
        self.version = version
        self.storage_options = storage_options
        self.columns = list(columns) if columns else None
        self.filters = filters

    def _load(self) -> "DeltaTable":
        require("deltalake", "delta")
        from deltalake import DeltaTable

        if isinstance(self.table, DeltaTable):
            dt = self.table
            if self.version is not None:  # move the given object to the requested version
                dt.load_as_version(self.version)
            return dt
        return DeltaTable(
            os.fspath(self.table),
            version=self.version,
            storage_options=self.storage_options,
        )

    def arrow_schema(self) -> Any:
        """Return the table schema as an Arrow schema without reading data (metadata)."""
        return self._load().schema().to_arrow()

    def to_relation(
        self,
        con: "duckdb.DuckDBPyConnection",
        *,
        columns: Sequence[str] | None = None,
    ) -> "duckdb.DuckDBPyRelation":
        dt = self._load()
        # Use the projection passed by the core if any; otherwise the columns set at construction.
        cols = list(columns) if columns is not None else self.columns
        arrow = dt.to_pyarrow_table(columns=cols, filters=self.filters)
        return con.from_arrow(exact_table(arrow))

    def __repr__(self) -> str:  # pragma: no cover
        return f"DeltaSource({self.table!r})"
