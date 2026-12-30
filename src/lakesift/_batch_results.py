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

"""What a result of `lake-sift batch` rests on, and the directory results are kept in.

A stored result may stand in for a new comparison (`--resume`) only when everything it rests on is
the same: the two sources and their versions, the options, and the versions of lake-sift and the
libraries it reads with. A source without a version that can be trusted has none, and its table is
compared again.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import re
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from lakesift import __version__

FORMAT = 1
_PACKAGES = ("duckdb", "pyarrow", "pyiceberg", "deltalake")


def _digest(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()


# --- versions ---------------------------------------------------------------------------------


class NoVersion(Exception):
    """Why a source has no version to compare a later one with."""


def packages() -> dict[str, str | None]:
    from importlib.metadata import PackageNotFoundError, version

    out: dict[str, str | None] = {"lake-sift": __version__}
    for name in _PACKAGES:
        try:
            out[name] = version(name)
        except PackageNotFoundError:
            out[name] = None
    return out


def source_version(source: Any) -> dict[str, Any]:
    """The version of what ``source`` reads now; NoVersion when nothing says it."""
    from lakesift.sources.delta import DeltaSource
    from lakesift.sources.iceberg import IcebergSource
    from lakesift.sources.parquet import ParquetSource, _is_local

    if isinstance(source, ParquetSource):
        stamp = source.version_stamp()
        files = stamp.get("files")
        if not files or any(None in f for f in files):
            raise NoVersion("the size and time of its files are not known")
        if _is_local(source.path):
            return {"kind": "files", "files": len(files), "sha256": _digest([_local(f[0]) for f in files])}
        names = [f[0] for f in files]
        with ThreadPoolExecutor(8) as pool:
            tags = list(pool.map(_etag, names))
        return {"kind": "etags", "files": len(files), "sha256": _digest([files, tags])}
    if isinstance(source, IcebergSource):
        stamp, table = source.version_stamp(), source.table
        where = getattr(table, "metadata_location", None)
        if not where or stamp.get("snapshot_id") is None:
            raise NoVersion("the Iceberg table has no metadata file or no snapshot")
        return {"kind": "iceberg", "snapshot_id": stamp["snapshot_id"],
                "sha256": _digest([str(table.metadata.table_uuid), where, stamp.get("files")])}
    if isinstance(source, DeltaSource):
        table = source._load()
        return {"kind": "delta", "version": table.version(),
                "sha256": _digest([str(table.table_uri), str(table.metadata().id)])}
    raise NoVersion(f"{getattr(source, 'product', type(source).__name__)} names no version of a table "
                    "that could be compared later")


def _local(path: str) -> list:
    st = os.stat(path)
    return [os.path.abspath(path), st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _etag(url: str) -> str:
    """The ETag of a remote file, which changes whenever its content does."""
    scheme, _, rest = url.partition("://")
    try:
        if scheme in ("http", "https"):
            import urllib.request

            with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as r:
                tag = r.headers.get("ETag")
        else:
            from pyarrow import fs

            scheme = {"s3a": "s3", "s3n": "s3", "gcs": "gs"}.get(scheme, scheme)
            store, _ = fs.FileSystem.from_uri(f"{scheme}://{rest.partition('/')[0]}")
            with store.open_input_file(rest) as f:
                found = {_text(k).lower(): _text(v) for k, v in (f.metadata() or {}).items()}
            tag = found.get("etag")
    except Exception as e:
        raise NoVersion(f"the ETag of a file could not be read ({type(e).__name__})") from None
    if not tag or tag.startswith("W/"):  # a weak one may stay when the bytes change
        raise NoVersion("a file has no ETag that changes with its content")
    return tag


def _text(v: Any) -> str:
    return v.decode("utf-8", "replace") if isinstance(v, bytes) else str(v)


# --- the directory ----------------------------------------------------------------------------


class Results:
    """``DIR/tables/<table>.json`` for every table that ran, ``DIR/summary.json`` and
    ``DIR/summary.md``. Each file is written whole or not at all."""

    def __init__(self, directory: str) -> None:
        self.dir = Path(directory)
        self.tables = self.dir / "tables"
        self.tables.mkdir(parents=True, exist_ok=True)
        tempfile.TemporaryFile(dir=self.tables).close()  # an error now, not after the first table

    def path(self, name: str) -> Path:
        plain = re.sub(r"[^A-Za-z0-9._-]", "_", name)[:80]
        return self.tables / f"{plain}-{hashlib.sha256(name.encode()).hexdigest()[:10]}.json"

    def save(self, name: str, report: dict, result: dict | None, basis: dict | None, why: str | None) -> None:
        """``report``: what people read. ``result`` and ``basis``: what `load` gives back."""
        from lakesift.result import json_dumps

        now = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        body = json.loads(json_dumps({
            "format": FORMAT, "table": name, "compared_at": now, "values": "masked", "report": report,
            "resume": {"basis": basis, "why_not": why, "result": result if basis else None}}))
        self.write(self.path(name), json_dumps({**body, "sha256": _digest(body)}, indent=2) + "\n")

    def load(self, name: str) -> dict | None:
        """The stored result of a table if it is whole and rests on something, else None."""
        try:
            record = json.loads(self.path(name).read_text(encoding="utf-8"))
            digest = record.pop("sha256")
            if (digest != _digest(record) or record["format"] != FORMAT or record["table"] != name
                    or not record["resume"]["basis"]):
                return None
            return {"compared_at": str(record["compared_at"]), "basis": record["resume"]["basis"],
                    "result": record["resume"]["result"]}
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None

    @staticmethod
    def write(path: Path, text: str) -> None:
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".tmp-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            os.unlink(tmp)
            raise
