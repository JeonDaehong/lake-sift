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

"""Databricks Delta table as a diff source
(``databricks:[profile/]catalog.schema.table[@version]``).

Written from the documentation; not yet verified against the real service. What it checks before
it trusts an answer is in :mod:`lakesift.engine.warehouses`.

The connection comes from ``DATABRICKS_SERVER_HOSTNAME`` (or ``DATABRICKS_HOST``),
``DATABRICKS_HTTP_PATH`` and ``DATABRICKS_TOKEN``, or from a profile of ``.databrickscfg`` (or the
file named by ``DATABRICKS_CONFIG_FILE``) named by ``profile/``. The operand names a table, never
a connection, so a token never has to be typed on a command line.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

from .database import ColumnRead, SpecError, looks_like_connection, parse_identifier, split_service
from .warehouse import WarehouseSource, read_ini, text_column_plan

PREFIX = "databricks:"
_WAREHOUSE = re.compile(r"^/?sql/1\.0/(warehouses|endpoints)/[A-Za-z0-9]+$")
_HOST = re.compile(r"^[A-Za-z0-9.\-]+$")


class DatabricksSpecError(SpecError):
    pass


def parse_spec(rest: str) -> tuple[str | None, str, str, str, int | None]:
    """``[profile/]catalog.schema.table[@version]`` -> (profile, catalog, schema, table, version).
    A name with other characters goes in backticks or double quotes."""
    if looks_like_connection(rest) and not re.fullmatch(r"[^/=:]+@\d+", rest):
        raise DatabricksSpecError(
            "a databricks: operand names a table, not a connection; put connection details in the "
            "DATABRICKS_* environment variables or a profile of .databrickscfg, and name the "
            "profile as databricks:<profile>/<catalog>.<schema>.<table>")
    quotes = "`\""
    try:
        profile, body = split_service(rest, "profile", quotes)
        names, pos = [], 0
        while True:
            name, pos = parse_identifier(body, pos, quotes=quotes, fold=False)
            names.append(name)
            if pos < len(body) and body[pos] == "." and len(names) < 3:
                pos += 1
                continue
            break
        if len(names) != 3:
            raise SpecError("expected <catalog>.<schema>.<table>")
        version = None
        if pos < len(body):
            if not re.fullmatch(r"@[0-9]{1,18}", body[pos:]):
                raise SpecError("expected @<version number> after the table")
            version = int(body[pos + 1:])
    except SpecError as e:
        raise DatabricksSpecError(str(e)) from None
    return profile, names[0], names[1], names[2], version


def column_plan(name: str, db_type: str) -> ColumnRead:
    from lakesift.engine.dialects import DatabricksDialect

    return text_column_plan(DatabricksDialect(), "Databricks", name, db_type)


def connection_settings(profile: str | None) -> dict[str, str]:
    """host, http_path, token. DiffError names what is missing."""
    from lakesift.core import DiffError

    env = os.environ.get
    if profile:
        path = Path(env("DATABRICKS_CONFIG_FILE") or Path.home() / ".databrickscfg").expanduser()
        ini = read_ini(path, profile, "profile")
        warehouse = ini.get("warehouse_id")
        got = {"host": ini.get("host"), "token": ini.get("token"),
               "http_path": ini.get("http_path")
               or (f"/sql/1.0/warehouses/{warehouse}" if warehouse else None)
               or env("DATABRICKS_HTTP_PATH")}
        where = f"profile {profile!r} (http_path may come from DATABRICKS_HTTP_PATH)"
    else:
        got = {"host": env("DATABRICKS_SERVER_HOSTNAME") or env("DATABRICKS_HOST"),
               "http_path": env("DATABRICKS_HTTP_PATH"), "token": env("DATABRICKS_TOKEN")}
        where = ("the environment (DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, "
                 "DATABRICKS_TOKEN)")
    missing = [k for k in ("host", "http_path", "token") if not got[k]]
    if missing:
        raise DiffError(f"no Databricks {', '.join(missing)} in {where}")
    got["host"] = re.sub(r"^https://", "", got["host"]).rstrip("/")
    if not _HOST.match(got["host"]):
        raise DiffError("the Databricks host is not a plain host name")
    if not _WAREHOUSE.match(got["http_path"]):
        raise DiffError("the Databricks HTTP path must name a SQL warehouse "
                        "(/sql/1.0/warehouses/<id>); other compute is not supported")
    return got


class DatabricksSource(WarehouseSource):
    """A Databricks Delta table at one version (the newest when the comparison starts, unless
    ``version`` is given). Opens one session on first use; :meth:`close` ends it."""

    kind = "databricks"
    product = "Databricks"
    column_plan = staticmethod(column_plan)

    def __init__(self, table: str, *, catalog: str, schema: str, version: int | None = None,
                 profile: str | None = None) -> None:
        super().__init__()
        self.catalog, self.schema, self.table = catalog, schema, table
        self.version, self.profile = version, profile

    @classmethod
    def from_spec(cls, rest: str) -> "DatabricksSource":
        profile, catalog, schema, table, version = parse_spec(rest)
        return cls(table, catalog=catalog, schema=schema, version=version, profile=profile)

    @property
    def label(self) -> str:
        from lakesift.engine.dialects import DatabricksDialect

        d = DatabricksDialect()
        name = ".".join(d.quote(p) for p in (self.catalog, self.schema, self.table))
        at = "" if self.version is None else f"@{self.version}"
        return f"databricks:{self.profile + '/' if self.profile else ''}{name}{at}"

    def version_stamp(self) -> dict:
        """What pins the rows this source reads: the one Delta version that every query names.
        Which one it is stands in the report's "engine" field. Not looked up here: the session is
        closed after the comparison, and a new one would find the table's newest version, which
        may be later than the one compared."""
        return {"kind": "databricks", "read": "at one version",
                "checked_by": "the Delta version named in every query"}

    def _open(self):
        from lakesift.engine.sides import SideError
        from lakesift.engine.warehouses import DatabricksSide, clean_error

        s = connection_settings(self.profile)
        try:
            from databricks import sql
        except ImportError:
            raise SideError('Databricks needs databricks-sql-connector: pip install '
                            '"lake-sift[databricks]"') from None
        try:
            conn = sql.connect(server_hostname=s["host"], http_path=s["http_path"],
                               access_token=s["token"], user_agent_entry="lake-sift",
                               enable_telemetry=False)
        except Exception as exc:
            raise SideError("cannot connect to Databricks: "
                            + clean_error(exc, (s["token"],))) from None
        try:
            return DatabricksSide(conn, self.catalog, self.schema, self.table,
                                  version=self.version, label=self.label, secrets=(s["token"],))
        except BaseException:
            conn.close()
            raise
