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

"""Value masking for everything lake-sift prints, serializes or stores.

A diff report travels: into CI logs, PR comments, job summaries, JSON files, the web UI's
history database. Cell values in it are often the very data that must not travel. So by
default every output shows only what a reviewer needs to locate a difference — the **key**,
**column names** and **counts** — and replaces every other value with `***`. Raw values
are printed only when the caller asks for them explicitly (`--show-values`,
`show_values=True`).

A NULL stays visible as NULL: whether a cell is empty is not the value itself, and without
it a NULL -> value change would read `*** -> ***`. Values are masked, not hashed: a hash of
a low-cardinality column (a status, a flag, a small integer) is trivially reversed by
hashing every candidate, and a keyed hash only adds a secret to manage.

Key values are shown. A key can itself be personal data (an e-mail address, an account
number); pick a surrogate key, or keep the report local, when it is.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

MASK_TEXT = "***"


class _Masked:
    """The placeholder for a hidden value. Prints bare (`***`, never `'***'`), and
    serializes to the JSON string "***"."""

    __slots__ = ()

    def __repr__(self) -> str:
        return MASK_TEXT

    __str__ = __repr__

    def __reduce__(self) -> str:  # a singleton, also across copy/pickle
        return "MASKED"


MASKED = _Masked()


def mask_value(v: Any) -> Any:
    """`None` stays `None`; anything else becomes `MASKED`."""
    return None if v is None else MASKED


def key_only(row: Mapping[str, Any], key: Iterable[str]) -> dict[str, Any]:
    """A row reduced to its key columns (an added/removed row with values hidden)."""
    return {k: row[k] for k in key if k in row}


def values_label(show_values: bool) -> str:
    """The `"values"` marker written into JSON output and stored runs."""
    return "shown" if show_values else "masked"
