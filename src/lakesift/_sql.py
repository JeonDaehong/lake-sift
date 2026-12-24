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

"""Small SQL helpers shared across the core and source adapters."""

from __future__ import annotations


def quote_identifier(name: str) -> str:
    """Safely quote a SQL identifier (column/table name) for DuckDB."""
    return '"' + name.replace('"', '""') + '"'


# Exact conversions between exact numbers and floats in DuckDB. DuckDB's own casts from DECIMAL
# to FLOAT/DOUBLE and back are not exact (CAST(0.1::DOUBLE AS DECIMAL(20,18)) gives
# 0.100000000000000000, though the double is 0.1000000000000000055...), so both directions go
# through text: parsing text into a float rounds correctly, printf('%.200f') prints a double's
# exact digits, and parsing those into a DECIMAL rounds half away from zero on the exact value.
# 200 digits hold every digit of a double that is the nearest one to a DECIMAL(38, s) value.


def exact_to_float(expr: str, float_type: str) -> str:
    """The float nearest to the integer or decimal ``expr`` (NULL when out of range)."""
    return f"TRY_CAST(CAST({expr} AS VARCHAR) AS {float_type})"


def float_to_exact(expr: str, exact_type: str, is_decimal: bool) -> str:
    """The float ``expr`` rounded to ``exact_type`` (NULL when it does not fit, NaN, infinity).

    Integers also go through text: DuckDB 1.x casts the double -2^127 to NULL as a HUGEINT. A
    non-integral float is never the nearest float of an integer, so how '%.0f' rounds it does
    not matter."""
    digits = 200 if is_decimal else 0
    return f"TRY_CAST(printf('%.{digits}f', CAST({expr} AS DOUBLE)) AS {exact_type})"
