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
"""The directory a DuckDB connection spills to when its work passes the memory limit.

Each connection gets one of its own, made inside the system's temp directory (``TMPDIR``, or
``TEMP`` on Windows) and readable by its user only, since it holds table data. DuckDB names its
spill files the same way in every process: with DuckDB 1.5, two processes that spill into one
directory crash.

`close` removes the directory. A connection that is dropped without it loses its directory when
it is collected or at the latest when Python exits. Only a process that is killed leaves it.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import weakref

import duckdb

PREFIX = "lake-sift-spill-"
_dirs: "weakref.WeakKeyDictionary[duckdb.DuckDBPyConnection, weakref.finalize]" = weakref.WeakKeyDictionary()


def _remove(path: str, pid: int) -> None:
    if os.getpid() == pid:  # not in a forked child, whose parent still uses it
        shutil.rmtree(path, ignore_errors=True)


def attach(con: "duckdb.DuckDBPyConnection") -> str:
    """Give ``con`` and its cursors a new spill directory. OSError when none can be made."""
    path = tempfile.mkdtemp(prefix=PREFIX)
    _dirs[con] = weakref.finalize(con, _remove, path, os.getpid())
    con.execute("SET GLOBAL temp_directory = ?", [path])
    return path


def close(con: "duckdb.DuckDBPyConnection") -> None:
    """Close ``con``, then remove its spill directory if `attach` made one."""
    try:
        con.close()
    finally:
        remove = _dirs.pop(con, None)
        if remove is not None:
            remove()
