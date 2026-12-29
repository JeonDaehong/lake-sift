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

"""The PostgreSQL source without a server: the operand, the type plan, the read-only guard, name
quoting, and that no password reaches the output. A fake connection records every statement."""

from __future__ import annotations

import json
import re

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import diff
from lakesift.cli import app
from lakesift.engine.sides import WriteRefused, check_read_only
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.postgres import PostgresSpecError, column_plan, parse_spec

psycopg = pytest.importorskip("psycopg")
runner = CliRunner()
SECRET = "pw-SENTINEL-7f3a"


# -- operand ------------------------------------------------------------------------------------


@pytest.mark.parametrize("spec, want", [
    ("orders", (None, "public", "orders")),
    ("Sales.Orders", (None, "sales", "orders")),  # bare names fold to lower case
    ('"Sales"."Orders"', (None, "Sales", "Orders")),
    ('wh/public."a.b/c"', ("wh", "public", "a.b/c")),
    ('"a""b"', (None, "public", 'a"b')),
    ("wh-1/s.t", ("wh-1", "s", "t")),
])
def test_operand(spec, want):
    assert parse_spec(spec) == want


@pytest.mark.parametrize("spec", [
    f"postgresql://user:{SECRET}@host/db", f"host=h password={SECRET} dbname=d",
    f"user:{SECRET}@host/t", "a.b.c", "a b", "", '"unterminated', '""', "bad service!/t",
])
def test_operand_refuses_connections_and_bad_names(spec):
    with pytest.raises(PostgresSpecError) as e:
        parse_spec(spec)
    assert SECRET not in str(e.value)


def test_connection_string_operand_is_an_error_without_echo():
    r = runner.invoke(app, [f"postgres:postgresql://u:{SECRET}@h/db", "x.parquet", "-k", "id"])
    assert r.exit_code == 2
    assert SECRET not in r.stdout + r.stderr
    assert "environment" in r.stderr


# -- type plan ----------------------------------------------------------------------------------


@pytest.mark.parametrize("pg_type, duck", [
    ("smallint", "SMALLINT"), ("integer", "INTEGER"), ("bigint", "BIGINT"),
    ("numeric(20,6)", "DECIMAL(20,6)"), ("numeric(38,0)", "DECIMAL(38,0)"),
    ("numeric(5)", "DECIMAL(5,0)"), ("real", "FLOAT"), ("double precision", "DOUBLE"),
    ("boolean", "BOOLEAN"), ("text", "VARCHAR"), ("character varying(10)", "VARCHAR"),
    ("character(4)", "VARCHAR"), ("date", "DATE"),
    ("timestamp without time zone", "TIMESTAMP"), ("timestamp(3) without time zone", "TIMESTAMP"),
    ("timestamp with time zone", "TIMESTAMP WITH TIME ZONE"), ("uuid", "UUID"), ("bytea", "BLOB"),
    ("time without time zone", "TIME"),
])
def test_exact_types(pg_type, duck):
    c = column_plan("c", pg_type)
    assert c.exact and c.duck_type == duck and c.reason is None


@pytest.mark.parametrize("pg_type", [
    "numeric", "numeric(39,2)", "numeric(3,5)", "numeric(3,-2)", "json", "jsonb", "interval",
    "integer[]", "money", "time with time zone", "xml", "point", "inet", "my_enum", "bit(3)",
])
def test_inexact_types_are_refused_with_a_reason(pg_type):
    c = column_plan("c", pg_type)
    assert not c.exact and c.reason


# -- read-only guard ----------------------------------------------------------------------------


@pytest.mark.parametrize("sql", [
    "SELECT 1", 'SELECT "a;b" FROM "t"', "SELECT 'x;--'", 'SELECT "drop" FROM "insert"',
    "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'", "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
    "ROLLBACK", "SHOW transaction_read_only", 'LOCK TABLE "public"."t" IN ACCESS SHARE MODE',
    'LOCK TABLE "s"."a;b", "t" IN ACCESS SHARE MODE',
])
def test_guard_lets_reads_through(sql):
    assert check_read_only(sql) == sql


@pytest.mark.parametrize("sql", [
    "INSERT INTO t VALUES (1)", "UPDATE t SET a = 1", "DELETE FROM t", "DROP TABLE t",
    "SELECT 1; DROP TABLE t", "SELECT * INTO x FROM t", "SELECT 1 -- x", "SELECT /* x */ 1",
    "SELECT $$a$$", "SELECT 'open", "COPY t TO STDOUT", "CREATE TABLE t (a int)",
    "SELECT nextval('s')", "SELECT 1 FOR UPDATE", "COMMIT", "CALL p()", "DO 'x'", "", "VACUUM",
    "SELECT \"a\" FROM t; SELECT 1", 'LOCK TABLE "t" IN ACCESS EXCLUSIVE MODE', "LOCK TABLE t IN ACCESS SHARE MODE",
    'LOCK TABLE "t" IN ACCESS SHARE MODE; DROP TABLE "t"', 'LOCK TABLE "t"', 'LOCK "t" IN ACCESS SHARE MODE',
])
def test_guard_refuses_everything_else(sql):
    with pytest.raises(WriteRefused):
        check_read_only(sql)


# -- a fake connection: every statement the source sends --------------------------------------


class _Info:
    host, port, dbname = "fake", 5432, "fake"


class _Cursor:
    def __init__(self, conn, named=False):
        self.conn, self.rows, self.itersize, self.named = conn, [], 100, named

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.conn.statements.append(sql)
        self.rows = self.conn.answer(sql)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        out, self.rows = self.rows, []
        return out

    def fetchmany(self, n):
        out, self.rows = self.rows[:n], self.rows[n:]
        return out

    def close(self):
        pass


class FakeConnection:
    info = _Info()

    settings = ("off", "1", "hex", "ISO, YMD", "postgres", "on", "repeatable read", 0)

    def __init__(self, columns):
        self.columns, self.statements = columns, []

    def cursor(self, name=None):
        return _Cursor(self, named=name is not None)

    def answer(self, sql):
        if "server_version_num" in sql:
            return [(160004, "UTF8")]
        if "pg_relation_size" in sql:
            return [(8192,)]
        if "format_type" in sql:
            return list(self.columns)
        if "reltuples" in sql:
            return [(3.0,)]
        if "current_setting('row_security')" in sql:
            return [self.settings]
        if "transaction_isolation" in sql:
            return [("repeatable read", "on", "2026-01-01 00:00:00+00")]
        if "count(DISTINCT __k)" in sql:  # the duplicate-key check
            return [(0,)]
        return []

    def close(self):
        pass


EVIL_TABLE = 'x"; DROP TABLE victim; --'
EVIL_COL = 'v"); DELETE FROM victim; --'


def _fake(monkeypatch, columns):
    conns = []

    def connect(dsn="", **kwargs):
        assert dsn == "" and "password" not in kwargs  # libpq finds the password itself
        conns.append(FakeConnection(columns))
        return conns[-1]

    monkeypatch.setattr(psycopg, "connect", connect)
    return conns


def _parquet(tmp_path, sql):
    path = tmp_path / "r.parquet"
    con = duckdb.connect()
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_every_statement_is_a_quoted_read(tmp_path, monkeypatch, engine):
    from lakesift.sources.postgres import PostgresSource

    conns = _fake(monkeypatch, [("id", "bigint"), (EVIL_COL, "text")])
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1)
    right = _parquet(tmp_path, f"SELECT 1 AS id, 'a' AS \"{EVIL_COL.replace(chr(34), chr(34) * 2)}\"")
    with diff(PostgresSource(EVIL_TABLE), ParquetSource(right), key=["id"], engine=engine) as res:
        res.is_empty()
        assert res.engine["database"]["left"]["snapshot"]["read_only"] is True
    (conn,) = conns
    sent = conn.statements
    assert sent, "nothing was sent"
    for sql in sent:
        check_read_only(sql)  # raises on anything that is not a single quoted read
    quoted_table = '"public"."x""; DROP TABLE victim; --"'
    quoted_col = '"v""); DELETE FROM victim; --"'
    data = [s for s in sent if "FROM " + quoted_table in s]
    assert data and any(quoted_col in s for s in data)
    # the names appear only quoted: remove the quoted forms and nothing of them is left
    for s in sent:
        rest = s.replace(quoted_table, "").replace(quoted_col, "")
        assert "victim" not in rest
    assert sent[0] == "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"
    begins = [s for s in sent if s.startswith("BEGIN")]
    assert begins and all(s.endswith("READ ONLY") for s in begins)
    assert sum(s == "ROLLBACK" for s in sent) == len(begins)
    assert "SET row_security = off" in sent
    # inside every pass: settings again, the lock, then the read-back, before any data query
    for i, s in enumerate(sent):
        if s.startswith("BEGIN"):
            rest = sent[i + 1:]
            assert "SET LOCAL row_security = 'off'" in rest[:12]
            lock = next(j for j, x in enumerate(rest) if x.startswith("LOCK TABLE"))
            assert rest[lock] == 'LOCK TABLE "public"."x""; DROP TABLE victim; --" IN ACCESS SHARE MODE'
            assert "current_setting('row_security')" in rest[lock + 1]
            assert not any(x.startswith("SELECT") for x in rest[:lock])


@pytest.mark.parametrize("bad, needle", [
    (0, "row_security"), (2, "bytea_output"), (5, "read-only"), (6, "repeatable read"), (7, "UTC"),
])
def test_a_setting_lost_inside_the_transaction_is_an_error(monkeypatch, bad, needle):
    """A pooler that hands over another session between transactions loses session settings;
    the pass reads them back and stops."""
    from lakesift.engine.sides import PostgresSide, SideError

    conns = _fake(monkeypatch, [("id", "bigint")])
    side = PostgresSide("", "t")
    wrong = list(FakeConnection.settings)
    wrong[bad] = {0: "on", 2: "escape", 5: "off", 6: "read committed", 7: 32400}[bad]
    conns[0].settings = tuple(wrong)
    with pytest.raises(SideError, match=needle):
        side.begin_pass()


def test_an_injected_statement_never_reaches_the_connection(monkeypatch):
    from lakesift.engine.sides import PostgresSide

    conns = _fake(monkeypatch, [("id", "bigint")])
    side = PostgresSide("", "t")
    side.begin_pass()
    before = len(conns[0].statements)
    with pytest.raises(WriteRefused):
        side.run("SELECT 1; DROP TABLE t", scan=False)
    with pytest.raises(WriteRefused):
        list(side.stream("DELETE FROM t"))
    assert len(conns[0].statements) == before


def test_inexact_compared_column_is_refused_before_any_row_is_read(tmp_path, monkeypatch):
    from lakesift.sources.postgres import PostgresSource

    conns = _fake(monkeypatch, [("id", "bigint"), ("doc", "jsonb"), ("amount", "numeric")])
    right = _parquet(tmp_path, "SELECT 1 AS id, '{}' AS doc, 1.5 AS amount")
    with pytest.raises(core.DiffError) as e:
        diff(PostgresSource("t"), ParquetSource(right), key=["id"])
    msg = str(e.value)
    assert "'doc'" in msg and "'amount'" in msg and "--exclude doc,amount" in msg
    assert not any(s.startswith("BEGIN") for s in conns[0].statements)


# -- secrets ------------------------------------------------------------------------------------


def test_password_never_reaches_output_when_the_connection_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("PGPASSWORD", SECRET)
    monkeypatch.setenv("PGHOST", "127.0.0.1")
    monkeypatch.setenv("PGPORT", "1")  # nothing listens there
    monkeypatch.setenv("PGUSER", "someone")
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "2")
    right = _parquet(tmp_path, "SELECT 1 AS id")
    for fmt in ([], ["--json"], ["--markdown"], ["--show-values", "--json"]):
        r = runner.invoke(app, ["postgres:public.t", right, "-k", "id", *fmt])
        assert r.exit_code == 2, r.stdout
        assert SECRET not in r.stdout + r.stderr
        assert "cannot connect to PostgreSQL" in r.stderr


def test_json_report_holds_no_connection_details(tmp_path, monkeypatch):
    from lakesift.sources.postgres import PostgresSource

    monkeypatch.setenv("PGPASSWORD", SECRET)
    _fake(monkeypatch, [("id", "bigint")])
    right = _parquet(tmp_path, "SELECT 1 AS id")
    with diff(PostgresSource("t", service="wh"), ParquetSource(right), key=["id"]) as res:
        import io

        buf = io.StringIO()
        res.write_json(buf, show_values=True)
    text = buf.getvalue()
    assert SECRET not in text
    j = json.loads(text)
    assert j["engine"]["database"]["left"]["source"] == 'postgres:wh/"public"."t"'
    assert not re.search(r"password|PGPASSWORD", text, re.I)
