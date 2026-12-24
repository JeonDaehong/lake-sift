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

"""Keep nanosecond timestamps exact on their way into DuckDB.

DuckDB reads a timestamp with a time zone as TIMESTAMP WITH TIME ZONE, which holds
microseconds, so a nanosecond-precision value loses its last three digits and two values
one nanosecond apart compare equal. These helpers turn such columns (also inside lists,
structs and maps) into UTC TIMESTAMP_NS, which DuckDB keeps exact. The instant is unchanged.
"""

from __future__ import annotations

from typing import Any

import pyarrow as pa


def exact_type(t: pa.DataType) -> pa.DataType:
    """`t` with every nanosecond timestamp-with-zone replaced by a plain UTC one."""
    if pa.types.is_timestamp(t):
        return pa.timestamp("ns") if t.unit == "ns" and t.tz is not None else t
    if pa.types.is_map(t):
        return pa.map_(exact_type(t.key_type), _field(t.item_field), t.keys_sorted)
    if pa.types.is_large_list(t):
        return pa.large_list(_field(t.value_field))
    if pa.types.is_fixed_size_list(t):
        return pa.list_(_field(t.value_field), t.list_size)
    if pa.types.is_list(t):
        return pa.list_(_field(t.value_field))
    if pa.types.is_struct(t):
        return pa.struct([_field(t.field(i)) for i in range(t.num_fields)])
    return t


def _field(f: pa.Field) -> pa.Field:
    return f.with_type(exact_type(f.type))


def exact_schema(schema: Any) -> Any:
    """The schema DuckDB should see; other schema objects are returned unchanged."""
    if not isinstance(schema, pa.Schema):
        return schema
    out = pa.schema([_field(f) for f in schema], metadata=schema.metadata)
    return schema if out.equals(schema) else out


def exact_table(table: Any) -> Any:
    """Cast an Arrow table so DuckDB keeps nanoseconds; other objects pass through."""
    if not isinstance(table, pa.Table):
        return table
    target = exact_schema(table.schema)
    return table if target is table.schema else table.cast(target)
