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

The core/renderers are unchanged. Takes a delta-rs `DeltaTable` and reads one version of it,
one Arrow batch at a time, into a DuckDB table (`lakesift.sources._stream`): the table is not
held whole in Python memory, and DuckDB spills beyond its memory limit. The version is fixed at
the first load, so the schema and the rows come from the same version.

Rows are read through delta-rs's pyarrow dataset, as `DeltaTable.to_pyarrow_table` does
(partition values from the log). A table whose protocol needs deletion vectors or column
mapping is read through delta-rs's query engine instead (`QueryBuilder`), which applies them.

deltalake is an optional dependency: `pip install "lake-sift[delta]"`.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Sequence

from lakesift.core import DiffError
from lakesift.sources._deps import require
from lakesift.sources._stream import load_reader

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
        self._dt: "DeltaTable | None" = None

    def _load(self) -> "DeltaTable":
        """The table at one version: the first load fixes it (the requested version, else the
        latest then), and every later call returns the same object, so a commit made during
        the comparison is not seen halfway."""
        if self._dt is not None:
            return self._dt
        require("deltalake", "delta")
        from deltalake import DeltaTable

        if isinstance(self.table, DeltaTable):
            dt = self.table
            if self.version is not None:  # move the given object to the requested version
                dt.load_as_version(self.version)
        else:
            dt = DeltaTable(
                os.fspath(self.table),
                version=self.version,
                storage_options=self.storage_options,
            )
        self._dt = dt
        return dt

    def _needs_engine(self, dt: "DeltaTable") -> list[str]:
        """Reader features the pyarrow dataset cannot apply. Column mapping is also turned on
        by a table property alone (reader version 2, no feature list), so that is checked too:
        read as a plain dataset, a mapped column would come back under its physical name."""
        features = list(getattr(dt.protocol(), "reader_features", None) or [])
        mode = (dt.metadata().configuration or {}).get("delta.columnMapping.mode", "none")
        if mode and mode.lower() != "none" and "columnMapping" not in features:
            features.append("columnMapping")
        return [f for f in ("deletionVectors", "columnMapping") if f in features]

    def version_stamp(self) -> dict:
        """What pins the rows this source reads: the table version."""
        return {"kind": "delta", "version": self._load().version(), "read": "once",
                "checked_by": "table version, fixed when first loaded"}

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
        features = self._needs_engine(dt)
        if features:
            return load_reader(con, self._engine_reader(dt, cols, features))
        from pyarrow.parquet import filters_to_expression

        flt = filters_to_expression(self.filters) if isinstance(self.filters, list) else self.filters
        # One file and a few batches ahead: pyarrow's default read-ahead holds many batches of
        # several files at once, which costs more memory than the DuckDB side.
        reader = dt.to_pyarrow_dataset().scanner(
            columns=cols, filter=flt, fragment_readahead=1, batch_readahead=2
        ).to_reader()
        return load_reader(con, reader)

    def _engine_reader(self, dt: "DeltaTable", cols: list[str] | None, features: list[str]):
        """Rows of a table that needs ``features`` (deletion vectors, column mapping), through
        delta-rs's query engine, which applies them."""
        try:
            from deltalake import QueryBuilder
        except ImportError:
            raise DiffError(
                f"this Delta table needs reader feature(s) {', '.join(features)}; reading it "
                "exactly needs deltalake with QueryBuilder (upgrade deltalake)."
            ) from None
        if self.filters is not None:
            raise DiffError(
                f"filters are not supported for a Delta table that needs {', '.join(features)}."
            )
        proj = "*" if cols is None else ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
        try:
            return QueryBuilder().register("t", dt).execute(f"SELECT {proj} FROM t")
        except Exception as e:  # e.g. a reader feature delta-rs does not support yet
            raise DiffError(f"deltalake cannot read this Delta table exactly: {e}") from e

    def __repr__(self) -> str:  # pragma: no cover
        return f"DeltaSource({self.table!r})"
