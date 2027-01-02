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

"""Stands in for the `redshift_connector` package when the live tests are rehearsed: the same
`connect()`, answered by a PostgreSQL (LAKESIFT_STANDIN_PG). What PostgreSQL has no word for
(masking and row-level security policies, roles, case-insensitive databases) is acted out just
enough for every step of the tests to run. It says nothing about Redshift.

Used only when this directory is on PYTHONPATH (`run_redshift_live.py --rehearse`).
"""

from __future__ import annotations

import atexit
import os
import re
import time

import psycopg
from warehouse_support import RedshiftOnPostgres

__version__ = "0 (stand-in)"

_STATE = """
CREATE TABLE IF NOT EXISTS rs_shim.passwords (usr text PRIMARY KEY, pw text);
CREATE TABLE IF NOT EXISTS rs_shim.members (usr text, rol text);
CREATE TABLE IF NOT EXISTS rs_shim.rls (tab text);
CREATE OR REPLACE FUNCTION rs_shim.user_is_member_of(u name, r text) RETURNS boolean LANGUAGE sql
  AS $f$ SELECT EXISTS (SELECT 1 FROM rs_shim.members WHERE usr = u AND rol = r) $f$;
GRANT USAGE ON SCHEMA rs_shim TO PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA rs_shim TO PUBLIC;
"""


# A service is further away than a local PostgreSQL: seconds added to every statement.
_DELAY = float(os.environ.get("LAKESIFT_STANDIN_DELAY", "0"))
_sent = [0]


@atexit.register
def _count():
    if "LAKESIFT_STANDIN_COUNT" in os.environ:
        with open(os.environ["LAKESIFT_STANDIN_COUNT"], "a", encoding="utf-8") as f:
            f.write(f"{os.environ.get('LAKESIFT_LIVE_PART')} {_sent[0]}\n")


class ProgrammingError(Exception):
    pass


class InterfaceError(Exception):
    pass


def _raise(exc: psycopg.Error):
    d = exc.diag
    if d.message_primary is None:
        raise InterfaceError(str(exc)) from None
    raise ProgrammingError({"S": d.severity, "C": d.sqlstate, "M": d.message_primary}) from None


def _home(**to):
    pg = psycopg.connect(os.environ["LAKESIFT_STANDIN_PG"], autocommit=True, **to)
    pg.prepare_threshold = None
    return pg


def _install(pg, collation="case_sensitive"):
    pg.execute("SELECT pg_advisory_lock(7)")  # several test processes start at once
    try:
        if pg.execute("SELECT to_regclass('rs_shim.passwords')").fetchone()[0] is None:
            RedshiftOnPostgres.install(pg)
            pg.execute(_STATE)
            pg.execute("CREATE OR REPLACE FUNCTION rs_shim.db_collation() RETURNS text LANGUAGE sql "
                       f"AS $f$ SELECT '{collation}'::text $f$")
    finally:
        pg.execute("SELECT pg_advisory_unlock(7)")


def connect(*, host, port, database, user, password, **_):
    if host != os.environ["LAKESIFT_STANDIN_HOST"]:
        raise InterfaceError("communication error", OSError(-2, "Name or service not known"))
    with _home() as pg:
        _install(pg)
        known = dict(pg.execute("SELECT usr, pw FROM rs_shim.passwords").fetchall())
        known[os.environ["LAKESIFT_STANDIN_ADMIN"]] = os.environ["LAKESIFT_STANDIN_PASSWORD"]
        if known.get(user) != password:
            raise ProgrammingError({"S": "FATAL", "C": "28000",
                                    "M": f'password authentication failed for user "{user}"'})
        admin = user == os.environ["LAKESIFT_STANDIN_ADMIN"]
        try:
            return Connection(_home(dbname=database, **({} if admin else {"user": user})), admin)
        except psycopg.Error as exc:
            _raise(exc)


_IGNORED = re.compile(r"CREATE (MASKING|RLS) POLICY|ALTER USER .* SESSION TIMEOUT")


class Connection(RedshiftOnPostgres):
    def __init__(self, pg, admin):
        super().__init__(pg)
        pg.execute("SET search_path = rs_shim, public")
        self.sees = admin or pg.execute("SELECT user_is_member_of(current_user, 'sys:secadmin')").fetchone()[0]
        self.admin = admin

    def close(self):
        self.pg.close()

    def answer(self, sql, params):
        _sent[0] += 1
        time.sleep(_DELAY)
        try:
            return self._answer(sql, params)
        except psycopg.Error as exc:
            _raise(exc)

    def _answer(self, sql, params):
        run = self.pg.execute
        if _IGNORED.match(sql):
            return [], []
        if m := re.match(r"CREATE USER (\w+) PASSWORD '([^']+)'", sql):
            run(f"CREATE USER {m[1]}")
            run("INSERT INTO rs_shim.passwords VALUES (%s, %s)", (m[1], m[2]))
            return [], []
        if m := re.match(r"DROP USER IF EXISTS (\w+)", sql):
            run("DELETE FROM rs_shim.passwords WHERE usr = %s", (m[1],))
            return [], []
        if m := re.match(r"GRANT ROLE (\S+) TO (\w+)", sql):
            run("INSERT INTO rs_shim.members VALUES (%s, %s)", (m[2], m[1]))
            return [], []
        if m := re.match(r'ATTACH MASKING POLICY (\w+) ON "(\w+)"\."(\w+)" ?\("?(\w+)"?\)', sql):
            policy, schema, table, column = m.groups()
            run("INSERT INTO rs_shim.svv_attached_masking_policy VALUES (%s, %s, %s)", (policy, schema, table))
            names = [r[0] for r in run("SELECT attname FROM pg_attribute WHERE attnum > 0 AND attrelid = "
                                       f"'\"{schema}\".\"{table}\"'::regclass ORDER BY attnum")]
            what = ", ".join(f"'***'::varchar(20) AS \"{c}\"" if c == column else f'"{c}"' for c in names)
            run(f'CREATE VIEW "{schema}"."{table}__seen" AS SELECT {what} FROM "{schema}"."{table}"')
            run(f'GRANT SELECT ON "{schema}"."{table}__seen" TO PUBLIC')
            return [], []
        if m := re.match(r'ATTACH RLS POLICY \w+ ON ("\w+"\."\w+")', sql):
            run("INSERT INTO rs_shim.rls VALUES (%s)", (m[1],))
            return [], []
        if re.match(r"(DETACH|DROP) (MASKING|RLS) POLICY|ALTER TABLE .* ROW LEVEL SECURITY", sql):
            return [], []
        if m := re.match(r"CREATE DATABASE (\w+) COLLATE CASE_INSENSITIVE", sql):
            run(f"CREATE DATABASE {m[1]}")
            with _home(dbname=m[1]) as pg:
                _install(pg, "case_insensitive")
            return [], []
        if not self.sees:
            sql = re.sub(r"\bsvv_attached_masking_policy\b",
                         "(SELECT * FROM svv_attached_masking_policy WHERE false) m", sql)
        if not self.admin:
            for (t,) in run("SELECT tab FROM rs_shim.rls").fetchall():
                if sql.startswith("EXPLAIN") and t in sql:
                    return ["QUERY PLAN"], [("XN RLS SecureScan t  (cost=0.00..0.01 rows=1 width=4)",)]
            if not sql.startswith("EXPLAIN") and not self.sees:
                for s, t in run("SELECT schema_name, table_name FROM rs_shim.svv_attached_masking_policy").fetchall():
                    sql = sql.replace(f'"{s}"."{t}"', f'"{s}"."{t}__seen"')
        sql = re.sub(r"\bvarbyte\(\d+\)", "bytea", sql, flags=re.I)
        if sql.startswith("CREATE"):
            sql = re.sub(r" COLLATE CASE_INSENSITIVE| WITH NO SCHEMA BINDING", "", sql, flags=re.I)
            sql = re.sub(r"\bsuper\b(?=[,)])", "json", sql, flags=re.I)
            sql = re.sub(r"varchar\(max\)", "varchar(65535)", sql, flags=re.I)
            sql = re.sub(r"\bvarbyte\b", "bytea", sql, flags=re.I)
        names, rows = super().answer(sql, params)
        if "format_type(" in sql:
            rows = [tuple("super" if v == "json" else v for v in r) for r in rows]
        return names, rows
