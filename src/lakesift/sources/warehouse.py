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

"""What the warehouse sources (Redshift, Databricks) share: how a column is read."""

from __future__ import annotations

import configparser
import re
from pathlib import Path
from typing import TYPE_CHECKING

from .database import ColumnRead, DatabaseSource

if TYPE_CHECKING:
    from lakesift.engine.dialects import Dialect

_DECIMAL = re.compile(r"^DECIMAL\((\d+),(\d+)\)$")
_KINDS = {
    "TINYINT": "int8", "SMALLINT": "int16", "INTEGER": "int32", "BIGINT": "int64",
    "FLOAT": "float32", "DOUBLE": "float64", "BOOLEAN": "bool", "VARCHAR": "string",
    "DATE": "date", "TIMESTAMP": "timestamp", "TIMESTAMP WITH TIME ZONE": "timestamptz",
    "BLOB": "binary",
}


def text_column_plan(d: "Dialect", product: str, name: str, db_type: str) -> ColumnRead:
    """Column ``name`` read as the exact text the bucket scan prints, and turned back into a
    value by lake-sift: neither the driver's parsing nor a session's print settings matter."""
    from lakesift.engine import normalize as n

    q = d.quote(name)
    rt = d.rule_type(db_type)
    kind = _KINDS.get(rt)
    m = _DECIMAL.match(rt)
    if m and int(m.group(1)) <= 38 and int(m.group(2)) <= int(m.group(1)):
        kind = "decimal"
    if kind is not None:
        family = d.family(db_type)
        note = None
        if d.name == "redshift" and re.match(r"character(\(|$)|bpchar", db_type.lower().strip()):
            note = "character(n): read without trailing spaces, as Redshift compares it"
        return ColumnRead(name, db_type, rt, d.fp_canon(q, family, n.own_mode(family), rt),
                          f"text:{kind}", note=note)
    if d.name == "redshift" and re.match(r"^time(\(\d\))? without time zone$|^time$",
                                         db_type.lower().strip()):
        return ColumnRead(name, db_type, "TIME", d.to_text(d.time_us(q)), "text:time")
    # shown, never compared: its text could be cut short or lose digits
    return ColumnRead(name, db_type, None, "'(not read)'", "text:string",
                      reason=f"{product} type {db_type} has no exact counterpart in the "
                             "comparison rules")


class WarehouseSource(DatabaseSource):
    allows_views = False  # a view can hide rows without a trace
    check_counts = True


def read_ini(path: Path, section: str, what: str) -> dict[str, str]:
    """One section of a connection file. Messages name the file and section, never a value."""
    from lakesift.core import DiffError

    # no interpolation (a password may hold %), no inherited defaults, no inline comments
    ini = configparser.RawConfigParser(default_section="\0none", strict=False)
    try:
        with open(path, encoding="utf-8") as f:
            ini.read_file(f)
    except (OSError, UnicodeDecodeError, configparser.Error):
        raise DiffError(f"cannot read the {what} file {path}") from None
    if not ini.has_section(section):
        raise DiffError(f"{what} {section!r} is not in {path}")
    return {k: v.strip() for k, v in ini.items(section) if v is not None}
