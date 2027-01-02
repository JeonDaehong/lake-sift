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

"""The list of tables `lake-sift batch` compares: an INI file with one section per table.

    [defaults]
    left = postgres:old/public.{name}
    right = iceberg:lake/sales.{name}
    key = id

    [orders]

    [order_items]
    key = order_id, line_no

A value in a table's section wins over `[defaults]`; `{name}` is the table's name. The option
names are those of the command line without the dashes.

INI because Python reads it without a new dependency on every version lake-sift supports (TOML
only from 3.11), it has comments, and it is easy to edit by hand.

The whole file is checked before any table is compared, and every problem is reported at once.
What configparser would read differently from what the file looks like is an error: a section or an
option inside an indented continuation, text after a section's `]`, `[DEFAULT]`.
"""

from __future__ import annotations

import configparser
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lakesift.cli import _changed_after, _columns, _pairs
from lakesift.core import ENGINES, DiffError

DEFAULTS = "defaults"
_LISTS = ("key", "exclude", "columns", "json-columns", "latest-by")
_FLAGS = ("allow-duplicates", "ignore-case", "explain", "allow-empty", "allow-unverified-masking")
OPTIONS = ("left", "right", *_LISTS, *_FLAGS, "tolerance", "engine", "rename", "deleted-flag",
           "changed-after", "group-by")
_REQUIRED = ("left", "right", "key")
_DATABASES = ("postgres:", "redshift:", "databricks:")


@dataclass(frozen=True)
class Table:
    name: str
    left: str
    right: str
    options: dict[str, Any] = field(default_factory=dict)  # keyword arguments of `diff()`
    allow_empty: bool | None = None  # None: the file does not say

    @property
    def connections(self) -> int:
        """Database connections the comparison holds: one per side that is a database."""
        return sum(s.startswith(_DATABASES) for s in (self.left, self.right))


class _Parser(configparser.ConfigParser):
    # The default also matches "[orders] key = id" and drops what follows the bracket.
    SECTCRE = re.compile(r"\[(?P<header>.+)\]\s*$")

    def __init__(self) -> None:
        # No interpolation: a path or a name may hold a %. No section is special: "\0" cannot be
        # written in the file, and [DEFAULT] is refused below.
        super().__init__(interpolation=None, default_section="\0", delimiters=("=",),
                         comment_prefixes=("#", ";"))


def read_tables(path: str) -> list[Table]:
    """The tables of the file, in its order; DiffError naming every problem in it."""
    try:
        text = Path(path).read_text(encoding="utf-8-sig")
    except OSError as e:
        raise DiffError(f"cannot read {path!r}: {e.strerror or e}") from None
    except UnicodeDecodeError:
        raise DiffError(f"{path!r} is not UTF-8 text") from None
    return parse_tables(text, path)


def parse_tables(text: str, path: str = "the table list") -> list[Table]:
    parser = _Parser()
    try:
        parser.read_string(text, source=path)
    except configparser.Error as e:
        raise DiffError(str(e).replace("\n", " ")) from None

    problems: list[str] = []
    defaults: dict[str, str] = {}
    sections: dict[str, dict[str, str]] = {}
    for header in parser.sections():
        name, values = header.strip(), dict(parser[header])
        if name != DEFAULTS and name.casefold() in ("default", DEFAULTS):
            problems.append(f"[{header}]: write [{DEFAULTS}] for the values every table gets; a table "
                            "cannot have this name")
            continue
        if not name or name in sections or (name == DEFAULTS and header != DEFAULTS):
            problems.append(f"[{header}]: " + (f"[{name}] is there twice" if name in sections
                                               else "spaces around the name"))
            continue
        problems += [f"[{name}] {p}" for p in _misread(values)]
        if name == DEFAULTS:
            defaults = values
            problems += [f"[{name}] {k} has no value" for k, v in values.items() if not v.strip()]
        else:
            sections[name] = values
    if problems:
        raise DiffError(_listed(path, problems))
    if not sections:
        raise DiffError(f"{path}: no table; write one [section] per table")

    tables = []
    for name, values in sections.items():
        try:
            tables.append(_table(name, defaults, values))
        except DiffError as e:
            problems.append(f"[{name}] {e}")
    problems += _same_sources(tables)
    if problems:
        raise DiffError(_listed(path, problems))
    return tables


_SHOWN = 20


def _listed(path: str, problems: list[str]) -> str:
    more = len(problems) - _SHOWN
    return "\n  ".join([f"{path}: no table was compared"] + problems[:_SHOWN]
                       + ([f"... and {more} more"] if more > 0 else []))


def _misread(values: dict[str, str]) -> list[str]:
    """Unknown options, and lines that are part of a value although they look like something else
    (an indented line continues the value above it)."""
    out = []
    for option, value in values.items():
        if option not in OPTIONS:
            out.append(f"unknown option {option!r}; known: {', '.join(OPTIONS)}")
            continue
        for line in value.split("\n")[1:]:
            line = line.strip()
            hidden = line.startswith("[") or (
                "=" in line and line.partition("=")[0].strip().lower() in OPTIONS)
            if line and (hidden or option not in (*_LISTS, "rename")):
                out.append(f"{option}: the indented line {line!r} would be read as part of the value "
                           "above it; write it without the indent")
    return out


def _flag(option: str, value: str) -> bool:
    states = configparser.ConfigParser.BOOLEAN_STATES
    if value.lower() not in states:
        raise DiffError(f"{option} must be yes or no, got {value!r}")
    return states[value.lower()]


def _table(name: str, defaults: dict[str, str], own: dict[str, str]) -> Table:
    values = dict(defaults)
    for option, value in own.items():
        if value.strip():
            values[option] = value
        elif option in defaults and option not in _REQUIRED:
            del values[option]  # "exclude =" in a table: not the default either
        else:
            raise DiffError(f"{option} has no value")
    values = {k: v.replace("{name}", name).strip() for k, v in values.items()}
    missing = [o for o in _REQUIRED if o not in values]
    if missing:
        raise DiffError(f"has no {' and no '.join(missing)}")

    lists = {o: _columns(o, values[o].replace("\n", ",")) for o in _LISTS if o in values}
    flags = {o: _flag(o, values[o]) for o in _FLAGS if o in values}
    allow_empty = flags.pop("allow-empty", None)
    options: dict[str, Any] = {**lists, **flags}
    if "rename" in values:
        options["rename"] = _pairs("rename", [values["rename"].replace("\n", ",")])
    if "deleted-flag" in values:
        options["deleted-flag"] = _columns("--deleted-flag", values["deleted-flag"])[0]
    if "group-by" in values:
        options["group-by"], *more = _columns("group-by", values["group-by"])
        if more:
            raise DiffError(f"group-by needs one column, got {values['group-by']!r}")
    if "changed-after" in values:
        options["changed-after"] = _changed_after(values["changed-after"])
    if "tolerance" in values:
        options["tolerance"] = _tolerance(values["tolerance"])
    if "engine" in values:
        options["engine"] = values["engine"]
        if values["engine"] not in ENGINES:
            raise DiffError(f"engine must be one of {', '.join(ENGINES)}, got {values['engine']!r}")
    options = {o.replace("-", "_"): v for o, v in options.items()}

    from lakesift.options import Options

    Options.parse(**{o: options.get(o) for o in (
        "rename", "json_columns", "deleted_flag", "latest_by", "changed_after")})
    table = Table(name, values["left"], values["right"], options, allow_empty)
    for side in (table.left, table.right):
        if side.startswith("sql:"):
            raise DiffError("a sql: source has a schema and no rows; it cannot be compared here")
    if options.get("allow_unverified_masking") and not any(
            s.startswith("redshift:") for s in (table.left, table.right)):
        raise DiffError("allow-unverified-masking is for a redshift: source, and neither side is one")
    if _address(table.left) == _address(table.right):
        raise DiffError(f"left and right are the same: {shown(table.left)}")
    return table


def _tolerance(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        number = math.nan
    if not (math.isfinite(number) and number >= 0):
        raise DiffError(f"tolerance must be a finite number >= 0, got {value!r}")
    return number


def _address(spec: str) -> str:
    """The same text for operands that plainly name the same thing."""
    kind = next((p for p in (*_DATABASES, "iceberg:", "delta:") if spec.startswith(p)), "")
    rest = spec[len(kind):].strip()
    if kind in ("postgres:", "redshift:"):
        service, sep, table = rest.rpartition("/")
        return f"{kind}{service}{sep}{table if '.' in table else 'public.' + table}"
    if kind in ("", "delta:") and "://" not in rest:
        rest = os.path.normcase(os.path.abspath(rest))
    return kind + rest


def _same_sources(tables: list[Table]) -> list[str]:
    """Two tables that compare the same pair: most often a default without {name}, which would
    compare one table again and again and never the others."""
    seen: dict[tuple[str, str], str] = {}
    out = []
    for t in tables:
        first = seen.setdefault((_address(t.left), _address(t.right)), t.name)
        if first != t.name:
            out.append(f"[{t.name}] compares the same left and right as [{first}]: {shown(t.left)} "
                       f"and {shown(t.right)}; is {{name}} missing?")
    return out


_QUERY = re.compile(r"(\w+://[^\s'\"?]*)\?[^\s'\"]*")
_USER = re.compile(r"(\w+://)[^\s/'\"@]*@")


def shown(text: str) -> str:
    """`text` without what may be a secret in a URL: a user and password, or the query of a
    signed link."""
    return _USER.sub(r"\1***@", _QUERY.sub(r"\1?***", text))
