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

"""Parquet source adapter (v0).

Local paths work with no setup. Remote paths (``s3://``, ``gs://``, ``http(s)://`` …) are
read through DuckDB's ``httpfs`` extension, which this adapter loads on demand; for S3 it
also wires up a credential-chain secret so the standard AWS environment (``AWS_*`` vars, a
shared profile, SSO, or an instance/IRSA role) is picked up automatically. No credentials
are ever read or stored by lake-sift itself — they stay in the environment DuckDB inherits.
"""

from __future__ import annotations

import os
import re
from typing import TYPE_CHECKING, Sequence

from lakesift._sql import quote_identifier as _q

if TYPE_CHECKING:
    import duckdb

# Schemes that are served over the network and need the httpfs extension. `s3a://` is a
# Hadoop-ism DuckDB doesn't grok, but people paste it; normalize it to `s3://` below.
_REMOTE_SCHEMES = ("s3://", "s3a://", "gs://", "gcs://", "r2://", "http://", "https://")
_S3_SCHEMES = ("s3://", "s3a://", "gs://", "gcs://", "r2://")


def _is_remote(path: str) -> bool:
    return path.startswith(_REMOTE_SCHEMES)


def _is_local(path: str) -> bool:
    """A plain path or file:// URL. Any other scheme (also one DuckDB reads through another
    extension, such as az:// or hf://) is remote: it is copied into DuckDB once."""
    return "://" not in path or path.startswith("file://")


def configure_remote_io(con: "duckdb.DuckDBPyConnection", path: str) -> None:
    """Prepare `con` to read a remote `path`, if it is one (no-op for local paths).

    Loads httpfs and, for S3-style URLs, registers a credential-chain secret so DuckDB
    authenticates the same way the AWS SDK would. Best-effort and idempotent: any failure
    is left for the actual read to surface with a real error message.
    """
    if not _is_remote(path):
        return
    try:
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
    except Exception:
        # Offline or extension unavailable — let read_parquet raise the concrete error.
        return
    if path.startswith(_S3_SCHEMES):
        # credential_chain covers AWS_* env vars, shared config/credentials, SSO, and
        # instance/IRSA roles — the same resolution order as the AWS SDK.
        try:
            con.execute(
                "CREATE SECRET lakesift_s3 (TYPE s3, PROVIDER credential_chain)"
            )
        except Exception:
            # Older DuckDB without credential_chain: fall back to explicit AWS_* env.
            _s3_secret_from_env(con)


def _s3_secret_from_env(con: "duckdb.DuckDBPyConnection") -> None:
    key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if not key or not secret:
        return  # nothing to configure; an anonymous/public bucket may still work
    parts = [f"KEY_ID '{_esc(key)}'", f"SECRET '{_esc(secret)}'"]
    token = os.environ.get("AWS_SESSION_TOKEN")
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if token:
        parts.append(f"SESSION_TOKEN '{_esc(token)}'")
    if region:
        parts.append(f"REGION '{_esc(region)}'")
    try:
        con.execute(f"CREATE SECRET lakesift_s3 (TYPE s3, {', '.join(parts)})")
    except Exception:
        pass


def _esc(value: str) -> str:
    return value.replace("'", "''")


# A TIME type (also TIME WITH TIME ZONE, or inside a nested type), but not TIME_NS.
_TIME_WORD = re.compile(r"\bTIME\b(?!_)")


def _duckdb_version() -> str:
    import duckdb

    return duckdb.__version__


class ParquetSource:
    """Reads a single Parquet file (or glob) into a DuckDB relation."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = os.fspath(path)

    def _scan(self) -> str:
        """The files as a FROM item. The path is written into the SQL, since DuckDB 1.5 runs a
        `from_query` with bound parameters at once and keeps every row in memory. In a DuckDB
        string only the single quote is special.

        can_have_nan: many writers leave NaN out of a column's min and max, and DuckDB 2.0 skips
        row groups by them, so a join on a float key missed the rows whose key is NaN."""
        return f"read_parquet('{_esc(self.path)}', can_have_nan=true)"

    def _select(self, columns: Sequence[str] | None) -> str:
        select = "*" if columns is None else ", ".join(_q(c) for c in columns)
        return f"SELECT {select} FROM {self._scan()}"

    def lazy_relation(
        self,
        con: "duckdb.DuckDBPyConnection",
        *,
        columns: Sequence[str] | None = None,
    ) -> "duckdb.DuckDBPyRelation":
        """The files as a relation that reads rows only when queried: enough for the schema,
        which needs the footers alone."""
        configure_remote_io(con, self.path)
        rel = con.from_query(self._select(columns))
        self._refuse_truncated_time(con, rel)
        if any("WITH TIME ZONE" in str(t) for t in rel.types):
            exact = self._exact_relation(con, rel)
            if exact is not None:
                rel = exact if columns is None else exact.project(", ".join(_q(c) for c in columns))
        return rel

    def to_relation(
        self,
        con: "duckdb.DuckDBPyConnection",
        *,
        columns: Sequence[str] | None = None,
    ) -> "duckdb.DuckDBPyRelation":
        rel = self.lazy_relation(con, columns=columns)
        if not _is_local(self.path):
            # Read remote files once, into DuckDB's own storage (it spills beyond the memory
            # limit): every query of the comparison then sees the same bytes, and they are
            # downloaded once instead of once per query.
            from lakesift.sources._stream import new_table_name

            name = new_table_name()
            # Not rel.create(): in DuckDB 1.5 that stops every other Python thread while it
            # asks the server about the files. (`rel` is this same query for a remote path.)
            con.execute(f"CREATE TABLE {_q(name)} AS {self._select(columns)}")
            return con.table(name)
        return rel

    def version_stamp(self) -> dict:
        """The files this source names, each with its size and modification time, to tell
        whether one changed during the comparison. Local files are read by every query, so a
        change at any point would mix two versions; remote files are read once."""
        if not _is_local(self.path):
            import duckdb

            con = duckdb.connect()
            con.execute("SET enable_progress_bar = false")  # see core.connect
            try:
                configure_remote_io(con, self.path)
                rows = con.execute(
                    "SELECT filename, size, CAST(last_modified AS VARCHAR) FROM read_blob(?) "
                    "ORDER BY filename", [self.path]
                ).fetchall()
            except Exception as e:
                return {"kind": "parquet", "read": "once", "checked_by": None,
                        "why": f"cannot read the files' size and modification time ({type(e).__name__})"}
            finally:
                con.close()
            return {"kind": "parquet", "read": "once",
                    "checked_by": "size and last-modified time (whole seconds)",
                    "files": [[f, int(n), m] for f, n, m in rows]}
        out = []
        for f in self._local_files():
            try:
                st = os.stat(f)
                out.append([f, st.st_size, st.st_mtime_ns])
            except OSError:
                out.append([f, None, None])
        return {"kind": "parquet", "read": "per query",
                "checked_by": "size and modification time", "files": out}

    def _local_files(self) -> list[str]:
        """The local files `read_parquet` reads for this path, as DuckDB lists them: Python's
        glob skips names that start with a dot, and a directory's own time does not move when a
        file in it is rewritten. Empty when they cannot be listed."""
        import duckdb

        sql = ("SELECT file_name FROM parquet_file_metadata(?)" if os.path.isdir(self.path)
               else "SELECT file FROM glob(?)")
        con = duckdb.connect()
        try:
            return sorted(r[0] for r in con.execute(sql, [self.path]).fetchall())
        except Exception:
            return []
        finally:
            con.close()

    def _refuse_truncated_time(
        self, con: "duckdb.DuckDBPyConnection", rel: "duckdb.DuckDBPyRelation"
    ) -> None:
        """Refuse nanosecond TIME columns that this DuckDB reads as microseconds.

        DuckDB before 1.5.x reads a Parquet TIME with nanosecond unit as TIME, dropping
        the last three digits, so two values one nanosecond apart would compare equal."""
        types = [str(t) for t in rel.types]
        if any("TIME_NS" in t for t in types) or not any(_TIME_WORD.search(t) for t in types):
            return
        from lakesift.core import DiffError, _first_row

        n = _first_row(
            con,
            "SELECT count(*) FROM parquet_schema(?) "
            "WHERE logical_type LIKE 'TimeType(%' AND logical_type LIKE '%NANOS=Nano%'",
            [self.path],
        )[0]
        if n:
            raise DiffError(
                f"{self.path} has TIME columns with nanosecond precision, and this DuckDB "
                f"({_duckdb_version()}) reads them as microseconds, so they cannot be compared "
                "exactly. Upgrade DuckDB."
            )

    def _exact_relation(
        self, con: "duckdb.DuckDBPyConnection", rel: "duckdb.DuckDBPyRelation"
    ) -> "duckdb.DuckDBPyRelation | None":
        """Read nanosecond timestamps with a time zone without losing digits.

        DuckDB reads them as TIMESTAMP WITH TIME ZONE (microseconds). Local files are read
        through a pyarrow dataset instead, with those columns cast to UTC TIMESTAMP_NS.
        Returns None when no column needs it.
        """
        import pyarrow.dataset as ds

        from lakesift.core import DiffError, _first_row
        from lakesift.sources._exact import exact_schema

        ns_utc = _first_row(
            con,
            "SELECT count(*) FROM parquet_schema(?) "
            "WHERE logical_type LIKE '%isAdjustedToUTC=1%' AND logical_type LIKE '%NANOS=Nano%'",
            [self.path],
        )[0]
        if not ns_utc:
            return None
        if not _is_local(self.path):
            raise DiffError(
                f"{self.path} has nanosecond timestamps with a time zone; they can only be "
                "compared exactly from local files. Download the files first."
            )
        files = self._local_files()
        if not files:
            raise DiffError(f"cannot list the files of {self.path} to read them exactly.")
        dataset = ds.dataset(files, format="parquet")
        if list(dataset.schema.names) != list(con.from_query(f"SELECT * FROM {self._scan()}").columns):
            raise DiffError(
                f"{self.path} has nanosecond timestamps with a time zone and partition "
                "columns in its path; this combination cannot be compared exactly yet."
            )
        target = exact_schema(dataset.schema)
        return con.from_arrow(ds.dataset(files, format="parquet", schema=target))

    def __repr__(self) -> str:  # pragma: no cover
        return f"ParquetSource({self.path!r})"
