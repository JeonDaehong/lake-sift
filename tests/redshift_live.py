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

"""What the tests against a real Amazon Redshift share (`test_redshift_live.py` and the "live"
half of `test_warehouse_standin.py`; `run_redshift_live.py` runs both).

They run only with LAKESIFT_TEST_REDSHIFT=1 and the REDSHIFT_* variables of an administrator of an
empty database made for this. They create and drop schemas, users, policies and a database there.
Never point them at a warehouse that holds anything. CI does not set the variable.

LAKESIFT_LIVE_EVIDENCE names a file that gets one JSON line per thing seen, so that one paid run
answers as much as possible whether or not the tests pass. Neither it nor an error message holds
the address or a password.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import math
import os
import re
import struct
import time
from decimal import Decimal

ON = os.environ.get("LAKESIFT_TEST_REDSHIFT") == "1"
STANDIN = "LAKESIFT_STANDIN_PG" in os.environ  # rehearsal: see redshift_standin/
NO_PROBE = os.environ.get("LAKESIFT_LIVE_NO_PROBE") == "1"
ADMIN = {k: os.environ.get("REDSHIFT_" + k.upper(), "") for k in ("host", "port", "database", "user", "password")}
_secrets = [ADMIN["host"], ADMIN["password"]]


def secret(text: str) -> str:
    """Never let ``text`` into the evidence."""
    _secrets.append(text)
    return text


def scrub(text: str) -> str:
    for s in filter(None, _secrets):
        text = text.replace(s, "<hidden>")
    return re.sub(r"\b\d{12}\b(?=\.)", "<account>", text)


def note(what: str, **seen) -> None:
    path = os.environ.get("LAKESIFT_LIVE_EVIDENCE")
    if path:
        line = scrub(json.dumps({"what": what, **seen}, default=str, ensure_ascii=False))
        with open(path, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def message(exc: BaseException) -> str:
    """A driver's whole error, as it is (only the evidence sees it)."""
    return scrub(f"{type(exc).__name__}: {exc}")[:1500]


class Connection:
    """One session of the real driver, with the settings lake-sift uses, or none of them."""

    def __init__(self, settings=True, **other):
        import redshift_connector

        to = {**ADMIN, **other}
        self.raw = redshift_connector.connect(
            host=to["host"], port=int(to["port"] or 5439), database=to["database"], user=to["user"],
            password=to["password"], ssl=True, sslmode="verify-full")
        self.raw.autocommit = True
        for k, v in (("timezone", "UTC"), ("enable_result_cache_for_session", "off"),
                     ("enable_case_sensitive_identifier", "true")) if settings else ():
            self.execute(f"SET {k} TO '{v}'")

    def execute(self, sql: str, params=()) -> list[tuple]:
        cur = self.raw.cursor()
        try:
            cur.paramstyle = "qmark"
            cur.execute(sql, tuple(params)) if params else cur.execute(sql)
            return [tuple(r) for r in cur.fetchall()] if cur.description else []
        finally:
            cur.close()

    def try_(self, sql: str) -> list[tuple] | str:
        """The rows, or the error as text. Outside a transaction an error ends nothing."""
        try:
            return self.execute(sql)
        except Exception as exc:
            return message(exc)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.raw.close()


def literal(v, t: str) -> tuple[str, list]:
    """``v`` as SQL of type ``t`` and its parameters. Only text is a parameter: a backslash in a
    Redshift literal is an escape."""
    if v is None:
        return f"CAST(NULL AS {t})", []
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE", []
    if isinstance(v, str):
        return f"CAST(? AS {t})", [v]
    if isinstance(v, bytes):
        return f"CAST(FROM_HEX('{v.hex()}') AS {t})", []
    if isinstance(v, float):
        text = "NaN" if math.isnan(v) else repr(v).replace("inf", "Infinity")
    elif isinstance(v, Decimal):
        text = f"{v:f}"
    elif isinstance(v, dt.datetime):
        text = (v if v.tzinfo is None else v.astimezone(dt.timezone.utc)).isoformat(" ")
    elif isinstance(v, (dt.date, dt.time)):
        text = v.isoformat()
    else:
        text = str(int(v))
    return f"CAST('{text}' AS {t})", []


# PostgreSQL type of the shared pools -> Redshift's. VARCHAR(n) counts bytes, TEXT is VARCHAR(256).
_TYPES = {"text": "character varying(65535)", "character varying(20)": "character varying(80)",
          "bytea": "varbyte(1000)", "uuid": None}


class OnRedshift:
    """The service itself, with the interface of the stand-ins of `test_warehouse_standin.py`."""

    name, live = "redshift", True

    def __init__(self):
        self.conn = Connection()
        self.schema = f"lsr_{os.getpid()}_{int(time.time()) % 100000}"
        self.conn.execute(f'CREATE SCHEMA "{self.schema}"')

    def close(self):
        self.conn.try_(f'DROP SCHEMA "{self.schema}" CASCADE')
        self.conn.close()

    @staticmethod
    def type(pg_type):
        return _TYPES.get(pg_type, pg_type)

    @staticmethod
    def catalog_type(t):
        return t.replace("varbyte", "binary varying")

    @staticmethod
    def holds(v, t) -> bool:
        """Whether a column of type ``t`` can hold ``v``: Redshift has no subnormal floats."""
        if not isinstance(v, float) or v == 0 or not math.isfinite(v):
            return True
        return abs(v) >= (struct.unpack("f", b"\x00\x00\x80\x00")[0] if t == "real" else 2.0**-1022)

    def table(self, name):
        return f'"{self.schema}".' + '"' + name.replace('"', '""') + '"'

    def execute(self, sql):
        return self.conn.execute(sql)

    select = execute

    def elsewhere(self, sql):
        other = Connection()
        try:
            other.execute(sql)
        finally:
            other.close()

    def load(self, table, names, types, rows):
        at = self.table(table)
        self.execute(f"DROP TABLE IF EXISTS {at}")
        self.execute(f"CREATE TABLE {at} (" + ", ".join(f'"{c}" {t}' for c, t in zip(names, types)) + ")")
        for start in range(0, len(rows), 500):
            lines, params = [], []
            for r in rows[start:start + 500]:
                cells = [literal(v, t) for v, t in zip(r, types)]
                lines.append(", ".join(c[0] for c in cells))
                params += [p for c in cells for p in c[1]]
            self.conn.execute(f"INSERT INTO {at} VALUES ({'), ('.join(lines)})", params)

    def source(self, table, version=None):
        from lakesift.sources.redshift import RedshiftSource

        return RedshiftSource(table, schema=self.schema)  # its own connection, as in real use

    own_source = source
