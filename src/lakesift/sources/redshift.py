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

"""Amazon Redshift table as a diff source (``redshift:[service/][schema.]table``).

Written from the documentation; not yet verified against the real service. What it checks before
it trusts an answer is in :mod:`lakesift.engine.warehouses`.

The connection comes from ``REDSHIFT_HOST``, ``REDSHIFT_PORT`` (5439), ``REDSHIFT_DATABASE``,
``REDSHIFT_USER`` and ``REDSHIFT_PASSWORD``, or from a service of the PostgreSQL service file
(``pg_service.conf``, or the file named by ``PGSERVICEFILE``) named by ``service/``. The operand
names a table, never a connection, so a password never has to be typed on a command line.
"""

from __future__ import annotations

import os
from pathlib import Path

from .database import ColumnRead, SpecError, looks_like_connection, parse_identifier, split_service
from .warehouse import WarehouseSource, read_ini, text_column_plan

PREFIX = "redshift:"
_SSL = ("verify-ca", "verify-full")


class RedshiftSpecError(SpecError):
    pass


def parse_spec(rest: str) -> tuple[str | None, str, str]:
    """``[service/][schema.]table`` -> (service or None, schema, table)."""
    if looks_like_connection(rest):
        raise RedshiftSpecError(
            "a redshift: operand names a table, not a connection; put connection details in the "
            "REDSHIFT_* environment variables or a service file (pg_service.conf), and name the "
            "service as redshift:<service>/<schema>.<table>")
    try:
        service, body = split_service(rest, "service")
        first, pos = parse_identifier(body, 0)
        if pos == len(body):
            return service, "public", first
        if body[pos] != ".":
            raise SpecError("expected <schema>.<table>")
        second, pos = parse_identifier(body, pos + 1)
        if pos != len(body):
            raise SpecError("expected <schema>.<table>")
    except SpecError as e:
        raise RedshiftSpecError(str(e)) from None
    return service, first, second


def column_plan(name: str, db_type: str) -> ColumnRead:
    from lakesift.engine.dialects import RedshiftDialect

    return text_column_plan(RedshiftDialect(), "Redshift", name, db_type)


def connection_settings(service: str | None) -> dict[str, str]:
    """host, port, database, user, password, sslmode. DiffError names what is missing."""
    from lakesift.core import DiffError

    if service:
        path = Path(os.environ.get("PGSERVICEFILE") or Path.home() / ".pg_service.conf")
        ini = read_ini(path, service, "service")
        got = {"host": ini.get("host"), "port": ini.get("port"), "database": ini.get("dbname"),
               "user": ini.get("user"),
               "password": ini.get("password") or os.environ.get("REDSHIFT_PASSWORD"),
               "sslmode": ini.get("sslmode")}
        where = f"service {service!r} (or REDSHIFT_PASSWORD for the password)"
    else:
        got = {k: os.environ.get("REDSHIFT_" + k.upper())
               for k in ("host", "port", "database", "user", "password", "sslmode")}
        where = "the environment (REDSHIFT_HOST, REDSHIFT_DATABASE, REDSHIFT_USER, REDSHIFT_PASSWORD)"
    missing = [k for k in ("host", "database", "user", "password") if not got[k]]
    if missing:
        raise DiffError(f"no Redshift {', '.join(missing)} in {where}")
    got["port"] = got["port"] or "5439"
    if not got["port"].isdigit():
        raise DiffError("the Redshift port is not a number")
    got["sslmode"] = got["sslmode"] or "verify-full"
    if got["sslmode"] not in _SSL:
        raise DiffError("the Redshift sslmode must be verify-full (the default) or verify-ca")
    return got


class RedshiftSource(WarehouseSource):
    """A Redshift table. Opens one connection on first use; :meth:`close` ends it."""

    kind = "redshift"
    product = "Redshift"
    column_plan = staticmethod(column_plan)
    masking_can_be_hidden = True

    def __init__(self, table: str, *, schema: str = "public", service: str | None = None) -> None:
        super().__init__()
        self.table, self.schema, self.service = table, schema, service
        self.allow_unverified_masking = False  # set by diff()

    @classmethod
    def from_spec(cls, rest: str) -> "RedshiftSource":
        service, schema, table = parse_spec(rest)
        return cls(table, schema=schema, service=service)

    @property
    def label(self) -> str:
        from lakesift.engine.dialects import RedshiftDialect

        d = RedshiftDialect()
        return (f"redshift:{self.service + '/' if self.service else ''}"
                f"{d.quote(self.schema)}.{d.quote(self.table)}")

    def side(self):
        side = super().side()
        side.allow_unverified_masking = self.allow_unverified_masking
        return side

    def not_verified(self) -> list[dict[str, str]]:
        if self._side is None or not self._side.masking_unverified:
            return []
        return [{"what": "masking",
                 "text": f"that no value of {self.label} is masked was stated by the user "
                         "(--allow-unverified-masking) and could not be verified: this Redshift "
                         "user cannot see masking policies"}]

    def version_stamp(self) -> dict:
        """What pins the rows this source reads: the snapshot of its one transaction (the scan and
        the read share it). Redshift has no table version to name or to compare afterwards, and
        asking again would need another connection, which sees a later snapshot."""
        return {"kind": "redshift", "read": "in one transaction",
                "checked_by": "the snapshot of one READ ONLY transaction"}

    def _open(self):
        from lakesift.engine.sides import SideError
        from lakesift.engine.warehouses import RedshiftSide, clean_error

        s = connection_settings(self.service)
        try:
            import redshift_connector
        except ImportError:
            raise SideError('Redshift needs redshift-connector: pip install "lake-sift[redshift]"') \
                from None
        try:
            conn = redshift_connector.connect(
                host=s["host"], port=int(s["port"]), database=s["database"], user=s["user"],
                password=s["password"], ssl=True, sslmode=s["sslmode"],
                application_name="lake-sift")
        except Exception as exc:
            raise SideError("cannot connect to Redshift: "
                            + clean_error(exc, (s["password"],))) from None
        try:
            return RedshiftSide(conn, self.table, schema=self.schema, label=self.label,
                                secrets=(s["password"],))
        except BaseException:
            conn.close()
            raise
