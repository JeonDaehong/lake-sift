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

"""Redshift and Databricks sources without either service: operands, connection settings, the
read-only guard, name quoting, the refusals, and that no password or token reaches the output.

A scripted connection answers what the vendors' documentation says a table answers. It shows what
lake-sift does with an answer, not that the service gives it."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import types

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import diff
from lakesift.cli import app
from lakesift.core import DiffError
from lakesift.engine import normalize as n
from lakesift.engine import warehouses as wh
from lakesift.engine.dialects import DIALECTS
from lakesift.engine.sides import SideError, WriteRefused
from lakesift.engine.warehouses import DatabricksSide, RedshiftSide, WarehouseSide
from lakesift.sources import databricks as dbx
from lakesift.sources import redshift as rs
from lakesift.sources.databricks import DatabricksSource, DatabricksSpecError
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.redshift import RedshiftSource, RedshiftSpecError

from warehouse_support import POLICY_COLUMNS, FakeWarehouse, databricks_rules, redshift_rules, table_json

runner = CliRunner()
SECRET = "tok-SENTINEL-5b1c"
KINDS = ("redshift", "databricks")
ID = {"redshift": [("id", "bigint")], "databricks": [("id", "bigint")]}
RULES = {"redshift": redshift_rules, "databricks": databricks_rules}
_REAL_PROBE = WarehouseSide.probe


@pytest.fixture(autouse=True)
def _no_probe(monkeypatch):
    """The scripted connection computes nothing; the self-check has its own test."""
    monkeypatch.setattr(WarehouseSide, "probe", lambda self, families: None)
    for k in ("HOST", "PORT", "DATABASE", "USER", "PASSWORD", "SSLMODE"):
        monkeypatch.delenv("REDSHIFT_" + k, raising=False)
    for k in ("HOST", "SERVER_HOSTNAME", "HTTP_PATH", "TOKEN", "CONFIG_FILE"):
        monkeypatch.delenv("DATABRICKS_" + k, raising=False)
    monkeypatch.delenv("PGSERVICEFILE", raising=False)


def _source(kind, conn, table="t", **kw):
    if kind == "redshift":
        src = RedshiftSource(table, **kw)
        src._open = lambda: RedshiftSide(conn, table, schema=src.schema, label=src.label)
    else:
        src = DatabricksSource(table, catalog="main", schema="s", **kw)
        src._open = lambda: DatabricksSide(conn, "main", "s", table, version=src.version,
                                           label=src.label)
    return src


def _parquet(tmp_path, sql):
    path = tmp_path / "r.parquet"
    con = duckdb.connect()
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


# -- operands -------------------------------------------------------------------------------------


@pytest.mark.parametrize("spec, want", [
    ("orders", (None, "public", "orders")), ("Sales.Orders", (None, "sales", "orders")),
    ('wh/"Sales"."a.b/c@d"', ("wh", "Sales", "a.b/c@d")),
])
def test_redshift_operand(spec, want):
    assert rs.parse_spec(spec) == want


@pytest.mark.parametrize("spec, want", [
    ("main.sales.orders", (None, "main", "sales", "orders", None)),
    ("Main.sales.Orders@12", (None, "Main", "sales", "Orders", 12)),
    ("prod/main.sales.orders@0", ("prod", "main", "sales", "orders", 0)),
    ("`my-cat`.sales.`a.b/c`", (None, "my-cat", "sales", "a.b/c", None)),
    ('"my cat".sales."a""b"@3', (None, "my cat", "sales", 'a"b', 3)),
    ("`a``b`.s.t", (None, "a`b", "s", "t", None)),
])
def test_databricks_operand(spec, want):
    assert dbx.parse_spec(spec) == want


@pytest.mark.parametrize("spec", [
    f"redshift://user:{SECRET}@host/db", f"host=h password={SECRET}", f"user:{SECRET}@host/t",
    "a.b.c", "a b", "", '"open', '""', "bad service!/t",
])
def test_redshift_operand_refuses_connections(spec):
    with pytest.raises(RedshiftSpecError) as e:
        rs.parse_spec(spec)
    assert SECRET not in str(e.value)


@pytest.mark.parametrize("spec", [
    f"https://token:{SECRET}@host", f"token:{SECRET}@host/c.s.t", f"access_token={SECRET}",
    "s.t", "t", "a.b.c.d", "a.b.c@", "a.b.c@main", "a.b.c@-1", "a.b.c@1x", "", "`a.b.c",
])
def test_databricks_operand_refuses_connections(spec):
    with pytest.raises(DatabricksSpecError) as e:
        dbx.parse_spec(spec)
    assert SECRET not in str(e.value)


# -- types ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("db_type, duck", [
    ("smallint", "SMALLINT"), ("integer", "INTEGER"), ("bigint", "BIGINT"),
    ("numeric(38,10)", "DECIMAL(38,10)"), ("real", "FLOAT"), ("double precision", "DOUBLE"),
    ("boolean", "BOOLEAN"), ("character varying(65535)", "VARCHAR"), ("character(4)", "VARCHAR"),
    ("date", "DATE"), ("timestamp without time zone", "TIMESTAMP"),
    ("timestamp with time zone", "TIMESTAMP WITH TIME ZONE"), ("binary varying(32767)", "BLOB"),
    ("time without time zone", "TIME"),
])
def test_redshift_exact_types(db_type, duck):
    c = rs.column_plan("c", db_type)
    assert c.exact and c.duck_type == duck


@pytest.mark.parametrize("db_type", [
    "super", "geometry", "geography", "hllsketch", "time with time zone", "numeric", "interval",
    "interval year to month", "character varying(65536)", "character varying(16000000)",
    "binary varying(32768)", "varbyte", "oid", "name", '"char"',
])
def test_redshift_inexact_types_are_refused(db_type):
    c = rs.column_plan("c", db_type)
    assert not c.exact and c.reason and '"c"' not in c.select


@pytest.mark.parametrize("db_type, duck", [
    ("tinyint", "TINYINT"), ("int", "INTEGER"), ("bigint", "BIGINT"), ("decimal(38,0)", "DECIMAL(38,0)"),
    ("float", "FLOAT"), ("double", "DOUBLE"), ("boolean", "BOOLEAN"), ("string", "VARCHAR"),
    ("string collate UTF8_BINARY", "VARCHAR"), ("varchar(10)", "VARCHAR"), ("date", "DATE"),
    ("timestamp", "TIMESTAMP WITH TIME ZONE"), ("timestamp_ntz", "TIMESTAMP"), ("binary", "BLOB"),
])
def test_databricks_exact_types(db_type, duck):
    c = dbx.column_plan("c", db_type)
    assert c.exact and c.duck_type == duck


@pytest.mark.parametrize("db_type", [
    "string collate UTF8_LCASE", "string collate UNICODE_CI", "array<int>", "map<string,int>",
    "struct<a:int>", "variant", "interval day", "void", "geometry(4326)",
])
def test_databricks_inexact_types_are_refused(db_type):
    c = dbx.column_plan("c", db_type)
    assert not c.exact and c.reason and "`c`" not in c.select


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("ci", ["id", "v"])
def test_databricks_text_under_another_collation_is_refused(ci, engine):
    """As a key and as a value, also when both sides have the same type: such a column's functions
    may take 'a' and 'A' for one text."""
    cols = [(c, "string collate UTF8_LCASE" if c == ci else "string") for c in ("id", "v")]
    conns = [FakeWarehouse(databricks_rules(cols)) for _ in "lr"]
    with pytest.raises(DiffError, match=f"'{ci}'.*UTF8_LCASE"):
        diff(*[_source("databricks", c) for c in conns], key=["id"], engine=engine)
    assert not any(s.startswith("SELECT __b") for c in conns for s in c.statements)


@pytest.mark.parametrize("kind", KINDS)
def test_the_services_own_hash_functions_are_not_used(kind):
    """Two tables of one service and the same types are still compared by md5 of the row text."""
    assert DIALECTS[kind].supports_native is False
    with pytest.raises(NotImplementedError):
        DIALECTS[kind].native_hash([("a", "text", "VARCHAR")], 0)


# -- every statement ------------------------------------------------------------------------------

EVIL_TABLE = {"redshift": 'x"; DROP TABLE victim; --', "databricks": "x`; DROP TABLE victim; --"}
EVIL_COL = {"redshift": 'v"); DELETE FROM victim; --', "databricks": "v`); DELETE FROM victim; --"}


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("kind", KINDS)
def test_every_statement_is_a_quoted_read(tmp_path, kind, engine):
    evil = EVIL_COL[kind]
    text = "character varying(20)" if kind == "redshift" else "string"
    conn = FakeWarehouse(RULES[kind]([("id", "bigint"), (evil, text)]))
    ident = '"' + evil.replace('"', '""') + '"'
    right = _parquet(tmp_path, f"SELECT 1 AS id, 'a' AS {ident}")
    src = _source(kind, conn, EVIL_TABLE[kind])
    with diff(src, ParquetSource(right), key=["id"], engine=engine) as res:
        assert res.summary()["added"] == 1
        assert res.engine["database"]["left"]["snapshot"]["read_only"] is True
    assert conn.closed
    q = DIALECTS[kind].quote
    side = RedshiftSide if kind == "redshift" else DatabricksSide
    data = [s for s in conn.statements if q(evil) in s]
    assert data
    for s in conn.statements:
        wh.check_read_only(s, side._extra_reads, side._escapes)
        assert "victim" not in s.replace(q(EVIL_TABLE[kind]), "").replace(q(evil), "")
    if kind == "redshift":
        begin = conn.statements.index("BEGIN READ ONLY")
        # the first query of the transaction reads the table: snapshot and lock at once
        assert conn.statements[begin + 1] == f'SELECT 1 FROM "public".{q(EVIL_TABLE[kind])} LIMIT 1'
        assert conn.statements[-1] == "ROLLBACK" and conn.autocommit is True
    else:
        reads = [s for s in conn.statements if s.startswith("SELECT") and q(EVIL_TABLE[kind]) in s]
        assert reads and all("VERSION AS OF 7" in s for s in reads)


@pytest.mark.parametrize("kind", KINDS)
def test_a_write_never_reaches_the_connection(kind):
    conn = FakeWarehouse(RULES[kind](ID[kind]))
    side = _source(kind, conn).side()
    side.begin_pass()
    before = len(conn.statements)
    for sql in ("DELETE FROM t", "SELECT 1; DROP TABLE t", "SELECT * INTO x FROM t", "OPTIMIZE t",
                "EXPLAIN ANALYZE SELECT 1", "RESTORE TABLE t", "UNLOAD ('x')", "SELECT 'a\\' || 'b'",
                "LOCK t", "USE CATALOG x"):
        with pytest.raises(WriteRefused):
            side.run(sql, scan=False)
        with pytest.raises(WriteRefused):
            list(side.stream(sql))
    assert len(conn.statements) == before


# -- refusals: never "same" when something could not be seen --------------------------------------

REFUSED = {
    "redshift": [
        ({"collation": [("case_insensitive",)]}, "case"),
        ({"relation": []}, "not found"),
        ({"relation": [(1, "v")]}, "not an ordinary table"),
        ({"relation": [(1, "m")]}, "not an ordinary table"),
        ({"lock": [(0,)]}, "no lock"),
        ({"plan": [("XN RLS SecureScan t  (cost=0.00..0.01 rows=1 width=4)",)]}, "row-level security"),
        ({"plan": [("XN LF SecureScan t",)]}, "row-level security"),
        ({"plan": []}, "plain scan"),
        ({"plan": [("XN Result",)]}, "plain scan"),
        ({"sees": [(False,)]}, "masking"), ({"sees": []}, "masking"), ({"sees": [(None,)]}, "masking"),
        ({"masks": [(1,)]}, "masking policy"),
        ({"settings": [("UTC", "on")]}, "enable_result_cache"),
        ({"settings": [("Asia/Seoul", "off")]}, "timezone"),
        ({"count": [(3,)]}, "3 were expected|where 3"),
    ],
    "databricks": [
        ({"detail": (["format", "id"], [("parquet", "x")])}, "not a Delta table"),
        ({"detail": (["format", "id"], [])}, "table details"),
        ({"json": [(table_json(type="VIEW"),)]}, "view"),
        ({"json": [(table_json(type="MANAGED_SHALLOW_CLONE"),)]}, "plain managed"),
        ({"json": [(table_json(provider="iceberg"),)]}, "plain managed"),
        ({"json": [("not json",)]}, "as documented"), ({"json": []}, "as documented"),
        ({"json": [(table_json(row_filter={"function_name": "f"}),)]}, "row filter"),
        ({"json": [(table_json(column_masks=[{"column_name": "id"}]),)]}, "column mask"),
        ({"filters": [(1,)]}, "row filter"), ({"masks": [(1,)]}, "column mask"),
        ({"filters": RuntimeError("no information_schema")}, "Databricks error"),
        ({"policies": (POLICY_COLUMNS, [("p", "ROW_FILTER") + (None,) * 6])}, "access policy"),
        ({"policies": (POLICY_COLUMNS, [("p", "COLUMN_MASK") + (None,) * 6])}, "access policy"),
        ({"policies": (POLICY_COLUMNS, [("p", "SOMETHING_NEW") + (None,) * 6])}, "access policy"),
        ({"policies": (["a", "b"], [])}, "as documented"),
        ({"policies": RuntimeError("PERMISSION_DENIED")}, "READ METADATA"),
        ({"ansi": [("ansi_mode", "false")]}, "ansi_mode"),
        ({"session": [("Asia/Seoul", "UTF8_BINARY")]}, "time zone"),
        ({"session": [("UTC", "UTF8_LCASE")]}, "collation"),
        ({"history": (["version"], [])}, "history"),
        ({"count": [(3,)]}, "3 were expected|where 3"),
    ],
}


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("kind, change, needle", [
    (k, c, m) for k in KINDS for c, m in REFUSED[k]])
def test_what_cannot_be_trusted_is_refused(tmp_path, monkeypatch, kind, change, needle, engine):
    """Both tables look empty, so anything but a refusal would say "same"."""
    conn = FakeWarehouse(RULES[kind](ID[kind], **change))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        _source(kind, conn) if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", right, "-k", "id", "--engine", engine])
    assert r.exit_code == 2, r.stdout + r.stderr
    import re

    assert re.search(needle, " ".join(r.stderr.split())), r.stderr


@pytest.mark.parametrize("kind", KINDS)
def test_two_empty_tables_are_the_same(tmp_path, monkeypatch, kind):
    """The control for the refusals above: with nothing wrong the same run ends with 0."""
    conn = FakeWarehouse(RULES[kind](ID[kind]))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        _source(kind, conn) if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", right, "-k", "id"])
    assert r.exit_code == 0, r.stderr
    assert ("snapshot read-only transaction" if kind == "redshift" else "Delta version 7") \
        in " ".join(r.stderr.split())


# -- "no value is masked" on the user's word ---------------------------------------------------------

ALLOW = "--allow-unverified-masking"
ORDINARY = {"sees": [(False,)]}  # no superuser and no sys:secadmin: sees no masking policy


def _run(monkeypatch, tmp_path, *args, kind="redshift", right="SELECT 1::BIGINT AS id WHERE false", **change):
    conn = FakeWarehouse(RULES[kind](ID[kind], **change))
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        _source(kind, conn) if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", _parquet(tmp_path, right), "-k", "id", *args], env={"COLUMNS": "1000"})
    return r.exit_code, r.stdout, r.stderr


@pytest.mark.parametrize("sees", [[(False,)], [(None,)], []])
def test_an_ordinary_redshift_user_is_refused_and_told_the_option(tmp_path, monkeypatch, sees):
    code, out, err = _run(monkeypatch, tmp_path, sees=sees)
    assert code == 2 and ALLOW in err and "sys:secadmin" in err and not out


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("fmt", [[], ["--summary"], ["--markdown"], ["--markdown", "--summary"], ["--json"]])
@pytest.mark.parametrize("differs", [False, True])
def test_every_report_says_that_masking_was_not_verified(tmp_path, monkeypatch, fmt, engine, differs):
    right = "SELECT 1::BIGINT AS id" + ("" if differs else " WHERE false")
    code, out, err = _run(monkeypatch, tmp_path, ALLOW, *fmt, "--engine", engine, right=right, **ORDINARY)
    assert code == int(differs), err
    assert "stated by the user" in out and "could not be verified" in out and "identical" not in out
    if fmt == ["--json"]:
        (item,) = json.loads(out)["not_verified"]
        assert (item["side"], item["what"]) == ("left", "masking")
    else:
        assert "not verified" in out.lower()
        assert differs or "in the values this user was shown" in out


@pytest.mark.parametrize("fmt", [[], ["--markdown"], ["--json"]])
def test_nothing_is_said_when_masking_was_verified(tmp_path, monkeypatch, fmt):
    """Also with the option given: a user who sees the policies is checked as always."""
    for args in ([], [ALLOW]):
        code, out, _ = _run(monkeypatch, tmp_path, *args, *fmt)
        assert code == 0 and "verified" not in out.replace('"not_verified":[]', "")


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("who", [{}, ORDINARY])
@pytest.mark.parametrize("change, needle", [c for c in REFUSED["redshift"] if "sees" not in c[0]])
def test_the_option_allows_nothing_else(tmp_path, monkeypatch, change, needle, who, engine):
    """A masking policy that is seen, row-level security and every other refusal stay errors."""
    import re

    code, _, err = _run(monkeypatch, tmp_path, ALLOW, "--engine", engine, **{**who, **change})
    assert code == 2 and re.search(needle, err), err


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_a_policy_attached_during_the_read_is_an_error_despite_the_option(tmp_path, engine):
    conn = FakeWarehouse(redshift_rules(ID["redshift"], masks=_later([(0,)], [(1,)]), **ORDINARY))
    with pytest.raises(DiffError, match="masking policy"):
        diff(_source("redshift", conn), ParquetSource(_parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")),
             key=["id"], engine=engine, allow_unverified_masking=True)


def test_the_option_does_not_stay_on_a_source(tmp_path):
    right = ParquetSource(_parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false"))
    src = _source("redshift", FakeWarehouse(redshift_rules(ID["redshift"], **ORDINARY)))
    with diff(src, right, key=["id"], allow_unverified_masking=True) as res:
        assert res.is_empty() and [i["side"] for i in res.not_verified] == ["left"]
        assert res.to_dict()["not_verified"] == res.not_verified
    with pytest.raises((DiffError, SideError), match="cannot see masking"):
        diff(src, right, key=["id"])


def test_both_sides_are_named(tmp_path):
    a, b = (_source("redshift", FakeWarehouse(redshift_rules(ID["redshift"], **who)), t)
            for who, t in ((ORDINARY, "one"), (ORDINARY, "two")))
    with diff(a, b, key=["id"], allow_unverified_masking=True) as res:
        assert [i["side"] for i in res.not_verified] == ["left", "right"]
        assert '"one"' in res.not_verified[0]["text"] and '"two"' in res.not_verified[1]["text"]


def test_the_option_without_a_redshift_table_is_an_error(tmp_path, monkeypatch):
    code, _, err = _run(monkeypatch, tmp_path, ALLOW, kind="databricks")
    assert code == 2 and "for a Redshift table" in err
    for mode in ("--schema-only", "--preview"):
        code, _, err = _run(monkeypatch, tmp_path, ALLOW, mode)
        assert code == 2 and "cannot be combined" in err


def test_batch_takes_the_option_per_table(tmp_path, monkeypatch):
    from lakesift._batch_file import parse_tables
    from lakesift._batch_worker import compare

    head = "[defaults]\nkey = id\nright = b/{name}\n"
    (t,) = parse_tables(head + "[t]\nleft = redshift:s.t\nallow-unverified-masking = yes\n")
    assert t.options["allow_unverified_masking"] is True
    with pytest.raises(DiffError, match="neither side is one"):
        parse_tables(head + "[t]\nleft = postgres:s.t\nallow-unverified-masking = yes\n")
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        _source("redshift", FakeWarehouse(redshift_rules(ID["redshift"], **ORDINARY)))
        if spec == "redshift:s.t" else ParquetSource(spec)))
    job = {"left": t.left, "right": right, "options": t.options, "threads": None, "memory_limit": "1GB"}
    result = compare(job)
    assert result["status"] == "different" and result["not_verified"][0]["what"] == "masking"
    with pytest.raises((DiffError, SideError), match="cannot see masking"):
        compare({**job, "options": {"key": ["id"]}})


def test_batch_never_reuses_a_result_that_rests_on_the_users_word(tmp_path, monkeypatch):
    """--resume without the option compares again, and is refused."""
    import lakesift._batch_results as results
    from lakesift._batch_worker import compare

    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        _source("redshift", FakeWarehouse(redshift_rules(ID["redshift"], **ORDINARY)))
        if spec == "redshift:s.t" else ParquetSource(spec)))
    without = {"left": "redshift:s.t", "right": right, "threads": None, "memory_limit": "1GB", "keep": True,
               "options": {"key": ["id"]}}
    allowed = {**without, "options": {"key": ["id"], "allow_unverified_masking": True}}
    got = compare(allowed)
    assert got["not_verified"] and got["basis"] is None and "no version" in got["no_basis"]
    # Even if a Redshift table had a version one day: the option is part of what a result rests on.
    monkeypatch.setattr(results, "source_version", lambda source: {"kind": "same"})
    basis = compare(allowed)["basis"]
    assert basis and compare({**allowed, "earlier": basis}) == {"status": "same as earlier"}
    with pytest.raises((DiffError, SideError), match="cannot see masking"):
        compare({**without, "earlier": basis})


def test_batch_reports_say_it_at_the_top_and_at_the_table():
    from rich.console import Console

    from lakesift._batch_file import Table
    from lakesift.batch import Outcome, Report, _stated_note
    from lakesift.render.batch import render_batch_human, render_batch_markdown

    result = {"rows": {"left": 3, "right": 3}, "summary": {},
              "not_verified": [{"side": "left", "what": "masking", "text": "was stated by the user"}]}
    plain = {"rows": {"left": 3, "right": 3}, "summary": {}}
    outcomes = [Outcome(Table(n, "redshift:s.t", "b", {"key": ["id"]}), "equal", None, r)
                for n, r in (("t", result), ("u", plain))]
    note = _stated_note(outcomes)
    assert note.startswith("1 of 2 results") and _stated_note(outcomes[1:]) is None
    report = Report(outcomes, [note], 1, None)
    out = io.StringIO()
    render_batch_human(report, Console(file=out, width=1000))
    for text in (out.getvalue(), render_batch_markdown(report)):
        assert text.index("could not verify") < text.index("not verified: left: was stated by the user")
    assert [bool(t["not_verified"]) for t in report.to_obj()["tables"]] == [True, False]


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("kind", KINDS)
def test_the_input_counts_as_checked(tmp_path, monkeypatch, kind, engine):
    """Not "unchecked", nothing sent after the comparison (a new session would see a newer
    version), and the report says what pinned the rows."""
    conns = []

    def source():
        # the table moves on: every look at the history finds a later version
        change = {} if kind == "redshift" else {
            "history": lambda sql: (["version"], [(7 + len(conns[-1].statements),)])}
        conns.append(FakeWarehouse(RULES[kind](ID[kind], **change)))
        return _source(kind, conns[-1])

    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        source() if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", right, "-k", "id", "--json", "--engine", engine])
    assert r.exit_code == 0, r.stderr
    j = json.loads(r.stdout)
    assert j["inputs"]["status"] == "unchanged"
    side = j["inputs"]["left"]
    assert side["kind"] == kind and side["unchanged"] is True
    assert "not checked" not in r.stderr
    if kind == "redshift":
        assert side["read"] == "in one transaction"
        assert conns[0].statements.count("BEGIN READ ONLY") == 1
        begin = conns[0].statements.index("BEGIN READ ONLY")
        reads = [i for i, s in enumerate(conns[0].statements) if 'FROM "public"."t"' in s]
        assert min(reads) > begin and conns[0].statements[-1] == "ROLLBACK"
    else:
        assert side["read"] == "at one version"
        version = j["engine"]["database"]["left"]["snapshot"]["version"]
        assert sum(s.startswith("DESCRIBE HISTORY") for s in conns[0].statements) == 1
        reads = [s for s in conns[0].statements if s.startswith("SELECT") and "`main`.`s`.`t`" in s]
        assert reads and all(f"VERSION AS OF {version}" in s for s in reads)
    before = len(conns[0].statements)
    with diff(source(), ParquetSource(right), key=["id"], engine=engine) as res:
        sent = len(conns[-1].statements)
        assert res.check_inputs()["status"] == "unchanged"
        assert len(conns) == 2 and len(conns[-1].statements) == sent and conns[-1].closed
    assert len(conns[0].statements) == before


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_file_rewritten_beside_a_warehouse_is_an_error(tmp_path, monkeypatch, kind, engine):
    """The warehouse side being pinned must not hide a change of the other one."""
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    src = _source(kind, FakeWarehouse(RULES[kind](ID[kind])))
    count = src.count_rows

    def count_rows():
        _parquet(tmp_path, "SELECT 1::BIGINT AS id, 'longer' AS more WHERE false")
        return count()

    src.count_rows = count_rows
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        src if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", right, "-k", "id", "--json", "--engine", engine])
    assert r.exit_code == 2, r.stdout + r.stderr
    if r.stdout.strip().endswith("}"):  # DuckDB may refuse the file itself first
        inputs = json.loads(r.stdout)["inputs"]
        assert inputs["left"]["unchanged"] is True and inputs["right"]["unchanged"] is False


@pytest.mark.parametrize("kind", KINDS)
def test_an_input_that_lost_its_stamp_does_not_pass_unnoticed(tmp_path, monkeypatch, kind):
    src = _source(kind, FakeWarehouse(RULES[kind](ID[kind])))
    monkeypatch.setattr(type(src), "version_stamp", lambda self: 1 / 0)
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    monkeypatch.setattr("lakesift.cli._source", lambda spec, **kw: (
        src if spec == "db" else ParquetSource(spec)))
    r = runner.invoke(app, ["db", right, "-k", "id"])
    assert r.exit_code == 2 and "could not be checked" in " ".join(r.stderr.split())


def _later(first, then, after=1):
    """An answer that changes after it was given ``after`` times."""
    seen = []

    def answer(sql):
        seen.append(sql)
        return first if len(seen) <= after else then
    return answer


@pytest.mark.parametrize("engine", ["bucket", "sql"])
@pytest.mark.parametrize("kind, name, first, then, after, needle", [
    ("redshift", "relation", [(1, "r")], [(2, "r")], 3, "replaced"),
    ("redshift", "catalog", [("id", "bigint")], [("id", "bigint"), ("x", "bigint")], 3, "changed"),
    ("redshift", "masks", [(0,)], [(1,)], 1, "masking policy"),
    ("redshift", "plan", [("XN Seq Scan on t",)], [("XN RLS SecureScan t",)], 1, "row-level"),
    ("databricks", "detail", (["format", "id"], [("delta", "a")]),
     (["format", "id"], [("delta", "b")]), 1, "replaced"),
    ("databricks", "policies", (POLICY_COLUMNS, []),
     (POLICY_COLUMNS, [("p", "ROW_FILTER") + (None,) * 6]), 2, "access policy"),
    ("databricks", "filters", [(0,)], [(1,)], 2, "row filter"),
])
def test_a_change_during_the_read_is_an_error(tmp_path, kind, name, first, then, after, needle, engine):
    conn = FakeWarehouse(RULES[kind](ID[kind], **{name: _later(first, then, after)}))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    with pytest.raises((DiffError, SideError), match=needle):
        diff(_source(kind, conn), ParquetSource(right), key=["id"], engine=engine)


@pytest.mark.parametrize("kind", KINDS)
def test_a_result_cut_short_is_an_error(tmp_path, kind):
    """The service says 3 rows, a limit lets 2 through; the file holds just those 2."""
    right = _parquet(tmp_path, "SELECT unnest([1, 2])::BIGINT AS id")
    conn = FakeWarehouse(RULES[kind](ID[kind], rows=3, data=[("1",), ("2",)]))
    with pytest.raises(DiffError, match="2 row.* 3 were expected"):
        diff(_source(kind, conn), ParquetSource(right), key=["id"], engine="sql")
    # the bucket scan lost a group
    conn = FakeWarehouse(RULES[kind](ID[kind], rows=3, scan=[(0, 2, 5, 0, 2, 0)]))
    with pytest.raises(DiffError, match="2 row.* 3 were expected"):
        diff(_source(kind, conn), ParquetSource(right), key=["id"], engine="bucket")
    # the scan saw all three rows, the read of the differing bucket did not return them
    conn = FakeWarehouse(RULES[kind](ID[kind], rows=3, scan=[(0, 3, 5, 0, 3, 0)], data=[("1",), ("2",)]))
    with pytest.raises(DiffError, match="2 row.* 3 were expected"):
        diff(_source(kind, conn), ParquetSource(right), key=["id"], engine="bucket")


@pytest.mark.parametrize("bad", ["1.5", " 1", "1e3", "0x1", "", 1, b"1"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_value_that_is_not_the_expected_text_is_an_error(tmp_path, kind, bad):
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    conn = FakeWarehouse(RULES[kind](ID[kind], rows=1, data=[(bad,)]))
    with pytest.raises(DiffError, match="cannot hold exactly"):
        diff(_source(kind, conn), ParquetSource(right), key=["id"], engine="sql")


def test_engine_compare_refuses_a_warehouse():
    from lakesift.engine import DuckDBSide, EngineError, compare

    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT 1::BIGINT AS id")
    side = _source("databricks", FakeWarehouse(databricks_rules(ID["databricks"]))).side()
    with pytest.raises(EngineError, match="lakesift.diff"):
        compare(DuckDBSide(con, "t"), side, ["id"])


def test_a_view_is_not_offered_as_a_way_out(tmp_path):
    conn = FakeWarehouse(redshift_rules([("id", "bigint"), ("doc", "super")]))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id, '{}' AS doc")
    with pytest.raises(DiffError, match="--exclude doc") as e:
        diff(_source("redshift", conn), ParquetSource(right), key=["id"])
    assert "view" not in str(e.value) and "BEGIN READ ONLY" not in conn.statements


def test_wide_tables_fall_back_to_reading_every_row(tmp_path):
    """The row text would pass Redshift's 65535-byte strings: no fingerprint, every row read."""
    cols = [("id", "bigint")] + [(f"c{i}", "integer") for i in range(1100)]
    conn = FakeWarehouse(redshift_rules(cols, rows=1, data=[("1",) * len(cols)]))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id, " + ", ".join(f"1 AS c{i}" for i in range(1100)))
    with diff(_source("redshift", conn), ParquetSource(right), key=["id"]) as res:
        assert res.engine["used"] == "sql" and "65535" in res.engine["reason"]
        assert res.is_empty()


# -- the self-check -------------------------------------------------------------------------------

FAMILIES = {n.INT, n.DECIMAL, n.FLOAT, n.BOOL, n.TEXT, n.DATE, n.TS, n.TSTZ, n.BLOB}


def _probe_side(kind, spoil=None):
    """A side whose service answers the self-check as expected, but for answer ``spoil``."""
    checks = wh.hash_checks(DIALECTS[kind])
    for fam in sorted(FAMILIES):
        checks += wh.probe_checks(DIALECTS[kind], fam)
    asked = []

    def answer(sql):
        k = sql.count(" AS r")
        part = list(range(len(asked), len(asked) + k))
        asked.extend(part)
        row = tuple(checks[i][2] for i in part)
        return [tuple((v or "") + "x" if i == spoil else v for i, v in zip(part, row))]

    total = sum(int(h, 16) for h in ("7fffffffffffffff", "7ffffffffffffffe", "7ffffffffffffffd"))
    conn = FakeWarehouse([(r"^SELECT sum", [(total if spoil != "sum" else total + 1,)]),
                          (r"\) p$", answer)] + RULES[kind](ID[kind]))
    return _source(kind, conn).side(), len(checks), asked


@pytest.mark.parametrize("kind", KINDS)
def test_the_self_check_catches_any_one_wrong_answer(kind):
    side, total, asked = _probe_side(kind)
    _REAL_PROBE(side, set(FAMILIES))
    assert len(asked) == total > 200
    _REAL_PROBE(side, set(FAMILIES))  # once per connection
    assert len(asked) == total
    for spoil in ["sum", *range(total)]:
        side, _, _ = _probe_side(kind, spoil)
        with pytest.raises(SideError, match="self|known|64-bit"):
            _REAL_PROBE(side, set(FAMILIES))


def test_the_redshift_self_check_reads_the_compared_table():
    """A query of constants alone runs where NaN = NaN, unlike the rows of a table: every statement
    of the self-check has to read the table, and no row of it may come along."""
    side, _, _ = _probe_side("redshift")
    _REAL_PROBE(side, set(FAMILIES))
    asked = [s for s in side._conn.statements if s.endswith(") p")]
    assert len(asked) > 5
    col = side.dialect.quote(side.columns()[0][0])
    for sql in asked:
        assert sql.endswith(f"FROM {side._from} WHERE {col} IS NULL AND {col} IS NOT NULL) p")


@pytest.mark.parametrize("kind", KINDS)
def test_a_service_that_prints_differently_is_an_error(tmp_path, monkeypatch, kind):
    monkeypatch.setattr(WarehouseSide, "probe", _REAL_PROBE)
    conn = FakeWarehouse(RULES[kind](ID[kind]))  # answers the self-check with nothing
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    with pytest.raises(SideError, match="self-check"):
        diff(_source(kind, conn), ParquetSource(right), key=["id"])


# -- connection settings and secrets --------------------------------------------------------------


def _fake_driver(monkeypatch, kind, connect):
    if kind == "redshift":
        mod = types.ModuleType("redshift_connector")
        mod.connect = connect
        monkeypatch.setitem(sys.modules, "redshift_connector", mod)
    else:
        pkg, sql = types.ModuleType("databricks"), types.ModuleType("databricks.sql")
        sql.connect, pkg.sql = connect, sql
        monkeypatch.setitem(sys.modules, "databricks", pkg)
        monkeypatch.setitem(sys.modules, "databricks.sql", sql)


def _env(monkeypatch, kind):
    if kind == "redshift":
        for k, v in {"HOST": "h.example", "DATABASE": "d", "USER": "u", "PASSWORD": SECRET}.items():
            monkeypatch.setenv("REDSHIFT_" + k, v)
        return "redshift:s.t"
    for k, v in {"SERVER_HOSTNAME": "https://h.example/", "TOKEN": SECRET,
                 "HTTP_PATH": "/sql/1.0/warehouses/abc123"}.items():
        monkeypatch.setenv("DATABRICKS_" + k, v)
    return "databricks:main.s.t"


@pytest.mark.parametrize("kind", KINDS)
def test_connection_arguments(tmp_path, monkeypatch, kind):
    calls = []
    conn = FakeWarehouse(RULES[kind](ID[kind]))
    _fake_driver(monkeypatch, kind, lambda **kw: calls.append(kw) or conn)
    spec = _env(monkeypatch, kind)
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id WHERE false")
    out = []
    for fmt in ([], ["--json"], ["--markdown"], ["--json", "--show-values"]):
        r = runner.invoke(app, [spec, right, "-k", "id", *fmt])
        assert r.exit_code == 0, r.stderr
        out.append(r.stdout + r.stderr)
    assert SECRET not in "".join(out) and SECRET not in "".join(conn.statements)
    kw = calls[0]
    if kind == "redshift":
        assert kw["ssl"] is True and kw["sslmode"] == "verify-full" and kw["port"] == 5439
        assert kw["password"] == SECRET
    else:
        assert kw["server_hostname"] == "h.example" and kw["enable_telemetry"] is False
        assert kw["access_token"] == SECRET


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("where", ["connect", "query"])
def test_a_driver_error_does_not_print_the_secret(tmp_path, monkeypatch, kind, where):
    err = RuntimeError(f"login failed with {SECRET} near 'private value'\nsecond line {SECRET}")
    if kind == "redshift":  # the driver raises the server's fields as a dict
        err = RuntimeError({"S": "ERROR", "M": f"login failed with {SECRET} near 'private value'"})
    conn = FakeWarehouse([(r"^SELECT|^DESCRIBE", err)])

    def connect(**kw):
        if where == "connect":
            raise err
        return conn

    _fake_driver(monkeypatch, kind, connect)
    spec = _env(monkeypatch, kind)
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    for fmt in ([], ["--json"], ["--show-values"]):
        r = runner.invoke(app, [spec, right, "-k", "id", *fmt])
        assert r.exit_code == 2
        text = r.stdout + r.stderr
        assert SECRET not in text and "private value" not in text and "login failed" in text


@pytest.mark.parametrize("kind", KINDS)
def test_missing_settings_are_named(monkeypatch, tmp_path, kind):
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    spec = _env(monkeypatch, kind)
    name = "REDSHIFT_PASSWORD" if kind == "redshift" else "DATABRICKS_TOKEN"
    monkeypatch.delenv(name)
    r = runner.invoke(app, [spec, right, "-k", "id"])
    assert r.exit_code == 2 and name in "".join(r.stderr.split())


def test_redshift_service_file(tmp_path, monkeypatch):
    f = tmp_path / "pg_service.conf"
    f.write_text("[wh]\nhost=h.example\nport=5440\ndbname=d\nuser=u\n"
                 f"password={SECRET}%x\n[noenc]\nhost=h\ndbname=d\nuser=u\npassword=p\nsslmode=disable\n")
    monkeypatch.setenv("PGSERVICEFILE", str(f))
    s = rs.connection_settings("wh")
    assert (s["host"], s["port"], s["password"]) == ("h.example", "5440", SECRET + "%x")
    with pytest.raises(DiffError, match="sslmode"):
        rs.connection_settings("noenc")
    with pytest.raises(DiffError, match="'other' is not in"):
        rs.connection_settings("other")
    f.write_text(f"password={SECRET}\n")  # not an INI file: the message must not quote it
    with pytest.raises(DiffError) as e:
        rs.connection_settings("wh")
    assert SECRET not in str(e.value) and e.value.__cause__ is None


def test_databricks_profile(tmp_path, monkeypatch):
    f = tmp_path / "cfg"
    f.write_text(f"[DEFAULT]\nhost = https://default.example\ntoken = {SECRET}\n"
                 f"[prod]\nhost = https://p.example/\ntoken = {SECRET}\nwarehouse_id = ab12\n")
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(f))
    s = dbx.connection_settings("prod")
    assert (s["host"], s["http_path"], s["token"]) == ("p.example", "/sql/1.0/warehouses/ab12", SECRET)
    with pytest.raises(DiffError, match="http_path"):
        dbx.connection_settings("DEFAULT")
    monkeypatch.setenv("DATABRICKS_HTTP_PATH", "sql/protocolv1/o/0/cluster")
    with pytest.raises(DiffError, match="SQL warehouse"):
        dbx.connection_settings("DEFAULT")


@pytest.mark.parametrize("kind", KINDS)
def test_json_report_holds_no_connection_details(tmp_path, kind):
    conn = FakeWarehouse(RULES[kind](ID[kind]))
    right = _parquet(tmp_path, "SELECT 1::BIGINT AS id")
    with diff(_source(kind, conn), ParquetSource(right), key=["id"]) as res:
        buf = io.StringIO()
        res.write_json(buf, show_values=True)
    j = json.loads(buf.getvalue())
    want = 'redshift:"public"."t"' if kind == "redshift" else "databricks:`main`.`s`.`t`"
    assert j["engine"]["database"]["left"]["source"] == want


# -- the real drivers, as far as they go without a service -------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_the_real_driver_takes_these_arguments_and_leaks_nothing(tmp_path, monkeypatch, kind):
    """Nothing listens at the address, so the driver itself fails to connect."""
    pytest.importorskip("redshift_connector" if kind == "redshift" else "databricks.sql")
    if kind == "redshift":
        import inspect

        import redshift_connector

        known = inspect.signature(redshift_connector.connect).parameters
        assert {"host", "port", "database", "user", "password", "ssl", "sslmode",
                "application_name"} <= set(known)
    spec = _env(monkeypatch, kind)
    if kind == "databricks":
        # the driver retries for minutes; the arguments are what is tested
        import databricks.sql as sql

        real = sql.connect
        monkeypatch.setattr(sql, "connect", lambda **kw: real(
            **kw, _retry_stop_after_attempts_count=1, _socket_timeout=2))
    monkeypatch.setenv("REDSHIFT_HOST", "127.0.0.1")
    monkeypatch.setenv("REDSHIFT_PORT", "1")
    monkeypatch.setenv("DATABRICKS_SERVER_HOSTNAME", "127.0.0.1")
    r = runner.invoke(app, [spec, _parquet(tmp_path, "SELECT 1::BIGINT AS id"), "-k", "id"])
    text = r.stdout + r.stderr
    assert r.exit_code == 2 and SECRET not in text
    assert "cannot connect to " in " ".join(text.split()), text


# -- the printed double ---------------------------------------------------------------------------


@pytest.mark.parametrize("v", [0.1, -1.5, 1.0, 2.0**0.5, 5e-324, 2.2250738585072014e-308, 1.7976931348623157e308,
                               float("inf"), float("-inf"), 0.0, 1e-290, 3.0, 2.0**-1074 * 3])
def test_a_printed_double_reads_back(v):
    text = n.float_fp_text(v)
    assert n.float_from_fp(text) == v
    con = duckdb.connect()
    assert con.execute(f"SELECT {DIALECTS['duckdb'].float_fp('x')} FROM (SELECT ?::DOUBLE AS x)",
                       [v]).fetchone()[0] == text


@pytest.mark.parametrize("text", ["", "p1", "1p", "1.5p3", "1p9999", "9007199254740993p52", "-0", "nan", "1p-1200"])
def test_a_text_that_is_not_a_double_is_refused(text):
    with pytest.raises(ValueError):
        n.float_from_fp(text)


def test_digest_fields_agree_between_dialects():
    con = duckdb.connect()
    text = "a'b\u00e9" * 3
    got = con.execute(f"SELECT {DIALECTS['duckdb'].field('v', n.M_TEXT, True)} FROM (SELECT ? AS v)",
                      [text]).fetchone()[0]
    assert got == "'" + hashlib.md5(text.encode()).hexdigest() + "'"
    assert core._is_database(RedshiftSource("t"))


@pytest.mark.parametrize("said, what", [("DDM", "a masking policy is attached"), ("RLS", "row-level security is on")])
def test_redshift_refusing_a_protected_table_is_explained(said, what):
    """What the service answers, to every user, while the setting is not the user's default."""
    side = RedshiftSide(FakeWarehouse(redshift_rules(ID["redshift"])), "t", schema="s", label="redshift:s.t")
    error = side._error(Exception({"M": f"{said} protected relation does not support session level config on "
                                        "case sensitivity being different from its default value."}))
    assert what in str(error) and "redshift:s.t" in str(error)


def test_redshift_finds_nan_by_its_text():
    """Comparisons with NaN answer differently for a stored value and for a constant."""
    assert DIALECTS["redshift"].is_nan("x") == "CAST(x AS VARCHAR(64)) = 'NaN'"
