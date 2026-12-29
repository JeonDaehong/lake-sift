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

"""Iceberg source adapter (v0.3) — reads a snapshot via PyIceberg.

The core/renderers are unchanged. Takes a PyIceberg `Table`. When the snapshot's files are
local Parquet files that hold exactly the table's columns, DuckDB reads them itself
(`lakesift.sources._iceberg_files`). Every other snapshot is read with PyIceberg's own scan (position deletes, schema evolution and partition values applied there),
one Arrow batch at a time, into a DuckDB table (`lakesift.sources._stream`): the table is not
held whole in Python memory, and DuckDB spills beyond its memory limit. PyIceberg refuses
equality deletes; such a snapshot is an error.

pyiceberg is an optional dependency: `pip install "lake-sift[iceberg]"`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence

from lakesift.core import DiffError
from lakesift.sources import _iceberg_files
from lakesift.sources._deps import require
from lakesift.sources._exact import exact_table
from lakesift.sources._stream import load_reader
from lakesift.sources.base import DataFileStats

if TYPE_CHECKING:
    import duckdb
    from pyiceberg.table import Table


def _file_by_file(scan: Any, tasks: list | None = None) -> Any:
    """A reader that reads the scan's data files one after another, each with its own delete
    files applied. PyIceberg's `to_arrow_batch_reader` reads every file at once in a thread
    pool and keeps each whole, so it holds about the whole table in memory; this holds one
    file. Without ``tasks`` planning happens here, so an equality delete file raises as it does
    there.

    Returns None when this PyIceberg does not have the pieces used here."""
    try:
        import pyarrow as pa
        from pyiceberg.io.pyarrow import ArrowScan, schema_to_pyarrow

        projected = scan.projection()
        target = schema_to_pyarrow(projected)
        arrow_scan = ArrowScan(scan.table_metadata, scan.io, projected, scan.row_filter,
                               scan.case_sensitive, scan.limit)
        to_batches = arrow_scan.to_record_batches
    except (ImportError, AttributeError, TypeError):
        return None
    if tasks is None:
        tasks = list(scan.plan_files())

    def batches():
        for task in tasks:
            yield from to_batches([task])

    return pa.RecordBatchReader.from_batches(target, batches()).cast(target)


class IcebergSource:
    """Reads a PyIceberg `Table` into a DuckDB relation.

    Pass an already-loaded Table directly (`IcebergSource(table)`), or load one from a
    catalog by name (`IcebergSource.from_catalog(...)`).
    """

    def __init__(
        self,
        table: "Table",
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        parent: bool = False,
        row_filter: Any = None,
        selected_fields: Sequence[str] | None = None,
    ):
        self.table = table
        self.snapshot_id = snapshot_id
        # A named branch or tag (e.g. "staging"). Enables the Write-Audit-Publish
        # pattern: diff a staging branch against main before merging. Mutually
        # exclusive with snapshot_id; ref takes precedence if both are given.
        self.ref = ref
        # Point at the *parent* of the resolved snapshot instead of the snapshot
        # itself (the `@^` operand). This makes "just before my job ran" addressable
        # from a table that only records where it is now: diff the current snapshot
        # against its parent to isolate exactly what a single commit did. See the
        # caveat on `_parent_snapshot_id` about multi-snapshot commits.
        self.parent = parent
        self.row_filter = row_filter
        self.selected_fields = tuple(selected_fields) if selected_fields else ("*",)
        # How the last `to_relation` read the rows, for the report's "engine" field.
        self.read_info: dict[str, Any] | None = None
        self._examined: tuple[Any, _iceberg_files.Plan] | None = None

    @classmethod
    def from_catalog(
        cls,
        catalog: str,
        identifier: str,
        *,
        snapshot_id: int | None = None,
        ref: str | None = None,
        parent: bool = False,
        row_filter: Any = None,
        selected_fields: Sequence[str] | None = None,
        **properties: Any,
    ) -> "IcebergSource":
        """Load the `identifier` table from a catalog (REST/Glue/SQL/etc.).

        `properties` is passed straight through to pyiceberg `load_catalog` (uri,
        credentials, etc.).
        """
        require("pyiceberg", "iceberg")
        from pyiceberg.catalog import load_catalog

        tbl = load_catalog(catalog, **properties).load_table(identifier)
        return cls(
            tbl,
            snapshot_id=snapshot_id,
            ref=ref,
            parent=parent,
            row_filter=row_filter,
            selected_fields=selected_fields,
        )

    def _resolved_snapshot(self) -> Any:
        """The snapshot this source reads (ref / snapshot_id / parent applied), or None."""
        if self.parent:
            return self.table.snapshot_by_id(self._parent_snapshot_id())
        return self._base_snapshot()

    def _read_schema(self) -> Any:
        """The Iceberg schema rows are read with: the resolved snapshot's own schema.

        Using the table's *current* schema for an older snapshot would hide every schema
        change made since then (an added, dropped or re-added column). Mirrors PyIceberg's
        scan: a pinned snapshot (id / ref / parent) is read with that snapshot's schema, an
        unpinned scan with the table's current schema — even when the current snapshot
        predates a metadata-only schema change.
        """
        if self.snapshot_id is None and self.ref is None and not self.parent:
            return self.table.schema()
        snap = self._resolved_snapshot()
        schema_id = getattr(snap, "schema_id", None) if snap is not None else None
        if schema_id is not None:
            schema = self.table.schemas().get(schema_id)
            if schema is not None:
                return schema
        return self.table.schema()

    def arrow_schema(self) -> Any:
        """Return the snapshot's schema as an Arrow schema without reading data (metadata)."""
        require("pyiceberg", "iceberg")
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        return schema_to_pyarrow(self._read_schema())

    def _base_snapshot(self) -> Any:
        """The snapshot this source resolves to before `parent` is applied.

        ref > snapshot_id > current snapshot, mirroring `_scan`'s precedence.
        """
        if self.ref is not None:
            snap_ref = self.table.refs().get(self.ref)
            if snap_ref is None:
                raise DiffError(f"Iceberg ref {self.ref!r} not found.")
            return self.table.snapshot_by_id(snap_ref.snapshot_id)
        if self.snapshot_id is not None:
            snap = self.table.snapshot_by_id(self.snapshot_id)
            if snap is None:
                raise DiffError(f"Iceberg snapshot {self.snapshot_id} not found.")
            return snap
        return self.table.current_snapshot()

    def _parent_snapshot_id(self) -> int:
        """Resolve the `@^` target: the parent of the base snapshot.

        Caveat: this assumes the job whose effect you want to isolate committed a
        *single* snapshot. Some writers split one logical change across two snapshots
        (pyiceberg `overwrite`, for instance, emits a DELETE then an APPEND), in which
        case `@^` steps back only one of them. Spark's `INSERT INTO`/`MERGE` commit
        atomically and are the intended fit. To be exact regardless of the writer,
        stamp the before/after snapshot ids yourself around the job.
        """
        base = self._base_snapshot()
        if base is None:
            raise DiffError("table has no snapshots; @^ needs a snapshot to take the parent of.")
        parent_id = base.parent_snapshot_id
        if parent_id is None:
            raise DiffError(
                f"snapshot {base.snapshot_id} has no parent (it is the table's first "
                "commit); @^ needs a prior snapshot to diff against."
            )
        return parent_id

    def _scan(self, fields: Sequence[str]) -> Any:
        """Build the configured scan (snapshot/ref/parent, row filter, projection)."""
        kwargs: dict[str, Any] = {"selected_fields": tuple(fields)}
        if self.parent:
            # Overrides ref/snapshot_id: scan the resolved snapshot's parent by id.
            kwargs["snapshot_id"] = self._parent_snapshot_id()
        elif self.snapshot_id is not None and self.ref is None:
            # snapshot_id is ignored when a ref is given (use_ref selects the snapshot).
            kwargs["snapshot_id"] = self.snapshot_id
        if self.row_filter is not None:  # None -> use the scan default (ALWAYS_TRUE)
            kwargs["row_filter"] = self.row_filter
        scan = self.table.scan(**kwargs)
        if self.ref is not None and not self.parent:  # scan a named branch/tag
            scan = scan.use_ref(self.ref)
        return scan

    def _file_plan(self, *, again: bool = False) -> _iceberg_files.Plan:
        """Whether DuckDB can read this snapshot's files itself. Decided once per snapshot and
        kept, so `version_stamp` before and after a comparison describes the same read."""
        meta = getattr(self.table, "metadata", None)
        pinned = (self.snapshot_id, self.ref, self.parent, repr(self.row_filter))
        if (again or self._examined is None or self._examined[0][0] is not meta
                or self._examined[0][1] != pinned):
            if self.row_filter is not None:
                plan = _iceberg_files.Plan("a row filter is set")
            else:
                try:
                    plan = _iceberg_files.examine(self._scan(("*",)), self.table.location())
                except Exception as e:  # PyIceberg's own read then gives the rows or the error
                    plan = _iceberg_files.Plan(f"its files could not be checked ({type(e).__name__})")
            self._examined = ((meta, pinned), plan)
        return self._examined[1]

    def _read_files(self, con: "duckdb.DuckDBPyConnection",
                    scan: Any) -> tuple["duckdb.DuckDBPyRelation | None", _iceberg_files.Plan]:
        plan = self._file_plan()
        if plan.why is None and tuple(map(tuple, _iceberg_files.file_stats(plan.files))) != plan.stats:
            plan = self._file_plan(again=True)  # a file was replaced since its footer was read
        rel, why = None, plan.why
        if why is None:
            try:
                rel = _iceberg_files.relation(con, plan, scan.projection())
                why = "DuckDB gives the files' columns other types"
            except Exception as e:
                why = f"DuckDB could not open the files ({type(e).__name__})"
        self.read_info = ({"reader": "duckdb", "data_files": len(plan.files)} if rel is not None
                          else {"reader": "pyiceberg", "reason": why})
        return rel, plan

    def to_relation(
        self,
        con: "duckdb.DuckDBPyConnection",
        *,
        columns: Sequence[str] | None = None,
    ) -> "duckdb.DuckDBPyRelation":
        require("pyiceberg", "iceberg")
        # Use the projection passed by the core if any; otherwise the fields set at construction.
        fields = tuple(columns) if columns is not None else self.selected_fields
        scan = self._scan(fields)
        rel, plan = self._read_files(con, scan)
        if rel is not None:
            return rel
        try:
            reader = _file_by_file(scan, plan.tasks)
            if reader is None and hasattr(scan, "to_arrow_batch_reader"):
                reader = scan.to_arrow_batch_reader()
            if reader is not None:
                return load_reader(con, reader)
            return con.from_arrow(exact_table(scan.to_arrow()))  # PyIceberg before 0.7
        except (NotImplementedError, ValueError) as e:
            if "equality delete" in str(e).lower():
                raise DiffError(
                    "this Iceberg snapshot has equality delete files, which PyIceberg cannot "
                    "apply; its rows cannot be read exactly. Compact the table first."
                ) from None
            raise

    def version_stamp(self) -> dict:
        """What pins the rows this source reads: the snapshot of the loaded table metadata.
        When DuckDB reads the data files itself, every query opens them again, so their sizes
        and modification times belong to it too."""
        snap = self._resolved_snapshot()
        plan = self._file_plan()
        if plan.why is None:
            return {"kind": "iceberg", "snapshot_id": getattr(snap, "snapshot_id", None),
                    "read": "per query",
                    "checked_by": "snapshot id of the loaded metadata, and size and modification "
                                  "time of each data file",
                    "files": _iceberg_files.file_stats(plan.files)}
        return {"kind": "iceberg", "snapshot_id": getattr(snap, "snapshot_id", None),
                "read": "once", "checked_by": "snapshot id of the loaded metadata"}

    def data_files(self) -> list[DataFileStats]:
        """Describe the scanned snapshot's data files from the manifests — no data read.

        Iceberg records, per data file, its path, row count, size, partition values and
        per-column bounds; planning a scan reads only those manifests. That is enough for
        `preview()` to reason about what changed between two snapshots without opening a
        single Parquet file.

        Bounds are stored keyed by field id and encoded as bytes, so they are decoded here
        against the table schema. A field we cannot resolve or decode is simply omitted —
        a missing bound means "unknown", which callers already treat conservatively.

        Raises:
            DiffError: a `row_filter` is set. Manifests count *whole files*, and planning
                only prunes files that cannot match — it cannot say how many rows inside a
                surviving file pass the filter. Every count here would then be an
                overcount, which silently breaks the guarantee that `preview()`'s
                added/removed figures are lower bounds on the real diff.
        """
        require("pyiceberg", "iceberg")
        from pyiceberg.conversions import from_bytes
        from pyiceberg.types import DoubleType, FloatType

        if self.row_filter is not None:
            raise DiffError(
                "preview cannot bound a filtered scan: Iceberg manifests count whole "
                "files, not the rows inside them that pass a row_filter. Preview the "
                "unfiltered source, or run the full diff."
            )

        schema = self._read_schema()
        types = {f.field_id: f.field_type for f in schema.fields}
        names = {f.field_id: f.name for f in schema.fields}
        specs = self.table.specs()

        def decode(raw_bounds: Any, nan_counts: dict[int, int]) -> dict[str, Any]:
            out: dict[str, Any] = {}
            for fid, raw in (raw_bounds or {}).items():
                if fid not in types:  # nested/dropped field — no top-level column to key it by
                    continue
                if isinstance(types[fid], (FloatType, DoubleType)) and nan_counts.get(fid) != 0:
                    # Iceberg leaves NaN out of float bounds, yet a diff pairs NaN keys with
                    # each other. A float bound covers every value only when the file
                    # records that it holds no NaN; without that record (PyIceberg's own
                    # writer records none) the bound proves nothing, so drop it.
                    continue
                try:
                    out[names[fid]] = from_bytes(types[fid], raw)
                except Exception:
                    continue  # undecodable bound == no bound
            return out

        def partition_of(file: Any) -> dict[str, Any]:
            """Partition values as {field name: value} (empty for unpartitioned tables)."""
            spec = specs.get(file.spec_id)
            if spec is None:
                return {}
            return {pf.name: file.partition[i] for i, pf in enumerate(spec.fields)}

        # Two sources over the same files still yield different rows if they project
        # different columns, so the projection discriminates a file's identity.
        # The read schema's field ids belong in the scope too: a file is read through them,
        # so a column dropped and re-added under the same name and type (a new field id)
        # makes the same file yield different rows (the new id has no data in it).
        wanted = set(self.selected_fields)
        read_fields = ",".join(
            f"{f.field_id}:{f.name}:{f.field_type}"
            for f in schema.fields
            if "*" in wanted or f.name in wanted
        )
        scope = ",".join(self.selected_fields) + "|" + read_fields

        out: list[DataFileStats] = []
        for task in self._scan(("*",)).plan_files():
            f = task.file
            nan_counts = dict(f.nan_value_counts or {})
            out.append(
                DataFileStats(
                    path=f.file_path,
                    record_count=f.record_count,
                    size_bytes=f.file_size_in_bytes,
                    partition=partition_of(f),
                    lower_bounds=decode(f.lower_bounds, nan_counts),
                    upper_bounds=decode(f.upper_bounds, nan_counts),
                    delete_files=frozenset(d.file_path for d in task.delete_files),
                    null_counts={
                        names[fid]: int(n)
                        for fid, n in (getattr(f, "null_value_counts", None) or {}).items()
                        if fid in names
                    },
                    scope=scope,
                )
            )
        return out

    def __repr__(self) -> str:  # pragma: no cover
        return f"IcebergSource({self.table!r})"
