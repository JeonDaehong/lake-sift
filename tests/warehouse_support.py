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

"""Stand-ins for the two warehouses. None of this is Redshift or Databricks. Only the tests that
need LAKESIFT_TEST_REDSHIFT=1 connect to a service (see ``redshift_live``).

* :class:`FakeWarehouse`: a scripted connection that records every statement (no engine at all).
* :class:`RedshiftOnPostgres`: Redshift's SQL run by a real PostgreSQL, with the functions and
  system views PostgreSQL does not have written after the Redshift documentation. It checks
  lake-sift's SQL and arithmetic, not Redshift's behaviour.
* :class:`DatabricksOnSpark`: Databricks SQL run by a local Apache Spark with Delta Lake, which
  share the SQL functions; Unity Catalog's answers are scripted.
"""

from __future__ import annotations

import json
import re

import pytest

_NAME = r"""((?:"(?:[^"]|"")*"|`(?:[^`]|``)*`|'[^']*'|[^'"`])*)"""


class Cursor:
    def __init__(self, conn):
        self.conn, self.rows, self.description, self.paramstyle = conn, [], None, "format"

    def execute(self, sql, params=None):
        self.conn.statements.append(sql)
        names, rows = self.conn.answer(sql, params)
        self.description = [(c,) for c in names]
        self.rows = [tuple(r) for r in rows]

    def fetchall(self):
        out, self.rows = self.rows, []
        return out

    def fetchmany(self, n):
        out, self.rows = self.rows[:n], self.rows[n:]
        return out

    def close(self):
        pass


class FakeWarehouse:
    """``rules``: (regular expression, answer) pairs tried in order; an answer is a list of rows,
    ``(names, rows)``, an exception to raise, or a function of the statement."""

    def __init__(self, rules):
        self.rules, self.statements, self.closed, self.autocommit = list(rules), [], False, False

    def cursor(self):
        return Cursor(self)

    def answer(self, sql, params):
        for pattern, out in self.rules:
            if re.search(pattern, sql, re.S):
                if callable(out) and not isinstance(out, type):
                    out = out(sql)
                if isinstance(out, BaseException):
                    raise out
                if isinstance(out, tuple):
                    return out
                width = len(out[0]) if out else 0
                return [f"c{i}" for i in range(width)], out
        return [], []

    def close(self):
        self.closed = True


def redshift_rules(columns, *, rows=0, **change):
    """What a Redshift table without policies answers. ``change`` replaces single answers."""
    a = {
        "collation": [("case_sensitive",)],
        "relation": [(100068, "r")],
        "catalog": [tuple(c) for c in columns],
        "lock": [(1,)],
        "plan": [("XN Seq Scan on t  (cost=0.00..1.00 rows=1 width=8)",)],
        "sees": [(True,)],
        "masks": [(0,)],
        "count": [(rows,)],
        "settings": lambda sql: [tuple(
            {"timezone": "UTC", "enable_result_cache_for_session": "off"}.get(k, "true")
            for k in re.findall(r"current_setting\('(\w+)'\)", sql))],
        "scan": [],
        "data": [],
        **change,
    }
    return [
        (r"db_collation", a["collation"]), (r"FROM pg_class", a["relation"]),
        (r"FROM pg_attribute", a["catalog"]), (r"svv_transactions", a["lock"]),
        (r"^EXPLAIN", a["plan"]), (r"svv_user_info", a["sees"]),
        (r"svv_attached_masking_policy", a["masks"]), (r"current_setting", a["settings"]),
        (r"^SELECT count\(\*\) FROM", a["count"]), (r"^SELECT __b", a["scan"]),
        (r"^SELECT 1 FROM", [(1,)]), (r"^SELECT", a["data"]),
    ]


def table_json(**change) -> str:
    return json.dumps({"table_name": "t", "type": "MANAGED", "provider": "delta", **change})


POLICY_COLUMNS = ["Policy Name", "Policy Type", "Catalog", "Schema", "Table", "Comment",
                  "on_securable_type", "on_securable_fullname"]


def databricks_rules(columns, *, rows=0, **change):
    """What a Unity Catalog Delta table without filters, masks or policies answers."""
    a = {
        "detail": (["format", "id", "name"], [("delta", "id-1", "t")]),
        "json": [(table_json(),)],
        "history": (["version", "operation"], [(7, "WRITE")]),
        "filters": [(0,)], "masks": [(0,)],
        "policies": (POLICY_COLUMNS, []),
        "ansi": [("ansi_mode", "true")],
        "session": [("UTC", "SYSTEM.BUILTIN.UTF8_BINARY")],
        "columns": [(c, t, None) for c, t in columns],
        "count": [(rows,)],
        "scan": [],
        "data": [],
        **change,
    }
    return [
        (r"^DESCRIBE DETAIL", a["detail"]), (r"AS JSON$", a["json"]),
        (r"^DESCRIBE HISTORY", a["history"]), (r"^DESCRIBE QUERY", a["columns"]),
        (r"information_schema\.row_filters", a["filters"]),
        (r"information_schema\.column_masks", a["masks"]),
        (r"^SHOW EFFECTIVE POLICIES", a["policies"]), (r"^SET ansi_mode$", a["ansi"]),
        (r"current_timezone", a["session"]), (r"^SELECT count\(\*\) FROM", a["count"]),
        (r"^SELECT __b", a["scan"]), (r"^SELECT", a["data"]),
    ]


# -- Redshift's SQL on PostgreSQL -----------------------------------------------------------------

_SHIM = r"""
CREATE SCHEMA IF NOT EXISTS rs_shim;
CREATE OR REPLACE FUNCTION rs_shim.strtol(t text, base int) RETURNS bigint LANGUAGE plpgsql
  IMMUTABLE AS $f$ BEGIN
    IF base <> 16 OR t COLLATE "C" !~ '^[0-9a-f]{1,15}$' THEN RAISE EXCEPTION 'strtol: %', t; END IF;
    RETURN ('x' || lpad(t, 16, '0'))::bit(64)::bigint; END $f$;
CREATE OR REPLACE FUNCTION rs_shim.rs_us(a timestamp, b timestamp) RETURNS bigint LANGUAGE sql
  IMMUTABLE AS $f$ SELECT (extract(epoch FROM b) * 1000000 - extract(epoch FROM a) * 1000000)::bigint $f$;
CREATE OR REPLACE FUNCTION rs_shim.rs_us(a time, b time) RETURNS bigint LANGUAGE sql
  IMMUTABLE AS $f$ SELECT (extract(epoch FROM b) * 1000000 - extract(epoch FROM a) * 1000000)::bigint $f$;
CREATE OR REPLACE FUNCTION rs_shim.rs_day(a date, b date) RETURNS bigint LANGUAGE sql
  IMMUTABLE AS $f$ SELECT (b - a)::bigint $f$;
CREATE OR REPLACE FUNCTION rs_shim.rs_hex(b bytea) RETURNS text LANGUAGE sql
  IMMUTABLE AS $f$ SELECT upper(encode(b, 'hex')) $f$;
CREATE OR REPLACE FUNCTION rs_shim.from_hex(t text) RETURNS bytea LANGUAGE sql
  IMMUTABLE AS $f$ SELECT decode(t, 'hex') $f$;
CREATE OR REPLACE FUNCTION rs_shim.rs_collate(t text, c text) RETURNS text LANGUAGE sql
  IMMUTABLE AS $f$ SELECT t $f$;
CREATE OR REPLACE FUNCTION rs_shim.db_collation() RETURNS text LANGUAGE sql
  AS $f$ SELECT 'case_sensitive'::text $f$;
CREATE OR REPLACE FUNCTION rs_shim.user_is_member_of(u name, r text) RETURNS boolean LANGUAGE sql
  AS $f$ SELECT false $f$;
CREATE OR REPLACE VIEW rs_shim.svv_user_info AS
  SELECT usename AS user_name, usesuper AS superuser FROM pg_user;
CREATE OR REPLACE VIEW rs_shim.svv_transactions AS
  SELECT pid, relation::bigint AS relation, mode AS lock_mode, granted FROM pg_locks;
CREATE TABLE IF NOT EXISTS rs_shim.svv_attached_masking_policy
  (policy_name text, schema_name text, table_name text);
"""


class RedshiftOnPostgres:
    """A redshift_connector-like connection whose statements PostgreSQL runs."""

    def __init__(self, pg):
        self.pg, self.statements, self.autocommit = pg, [], False
        self.settings = {}

    @staticmethod
    def install(pg):
        pg.execute(_SHIM)
        pg.execute("SET search_path = rs_shim, public")

    def cursor(self):
        return Cursor(self)

    def close(self):
        self.pg.execute("ROLLBACK") if self.pg.info.transaction_status else None

    def answer(self, sql, params):
        m = re.fullmatch(r"SET (\w+) TO '(\w+)'", sql)
        if m and m.group(1) != "timezone":
            self.settings[m.group(1)] = m.group(2)
            return [], []
        if self.settings.get("enable_case_sensitive_identifier") != "true":
            # as Redshift does: quoted names fold to lower case as well
            sql = re.sub(r'"(?:[^"]|"")*"', lambda q: q.group().lower(), sql)
        for k, v in self.settings.items():
            sql = sql.replace(f"current_setting('{k}')", f"CAST('{v}' AS text)")
        if sql == "BEGIN READ ONLY":  # Redshift's transactions always read one snapshot
            sql = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
        sql = (sql.replace("DATEDIFF(microsecond, ", "rs_us(").replace("DATEDIFF(day, ", "rs_day(")
               .replace("TO_HEX(", "rs_hex(").replace("COLLATE(", "rs_collate("))
        if params:
            sql = sql.replace("%", "%%").replace("?", "%s")
        cur = self.pg.execute(sql, params or None)
        if cur.description is None:
            return [], []
        rows = cur.fetchall()
        if "format_type(" in sql:
            rows = [(c, "binary varying(1000)" if t == "bytea" else t) for c, t in rows]
        return [d.name for d in cur.description], rows


# -- Databricks SQL on Apache Spark ---------------------------------------------------------------


def start_spark(tmp):
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.master("local[4]").appName("lake-sift-tests")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.warehouse.dir", str(tmp / "wh"))
         .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={tmp}")
         .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC"))
    spark = configure_spark_with_delta_pip(b).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class DatabricksOnSpark:
    """A databricks-sql-connector-like connection whose statements a local Spark runs. What only
    Unity Catalog knows (filters, masks, policies, the JSON description) is scripted."""

    def __init__(self, spark):
        self.spark, self.statements = spark, []

    def cursor(self):
        return Cursor(self)

    def close(self):
        pass

    def answer(self, sql, params):
        if "information_schema." in sql:
            return ["c"], [(0,)]
        if sql.startswith("SHOW EFFECTIVE POLICIES"):
            return POLICY_COLUMNS, []
        if sql.endswith(" AS JSON"):
            return ["json"], [(table_json(),)]
        if sql == "SET ansi_mode = true":
            self.spark.conf.set("spark.sql.ansi.enabled", "true")
            return [], []
        if sql == "SET ansi_mode":
            return ["key", "value"], [("ansi_mode", self.spark.conf.get("spark.sql.ansi.enabled"))]
        df = self.spark.sql(sql)
        return df.columns, [tuple(r) for r in df.collect()]
