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

"""Redshift's own behaviour: what only the service can answer. See `redshift_live` for when this
runs and `run_redshift_live.py` for how."""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import sys
import threading
import time

import duckdb
import pytest
from typer.testing import CliRunner

import redshift_live as live
from lakesift import batch, diff
from lakesift.cli import app
from lakesift.core import DiffError
from lakesift.engine import normalize as n
from lakesift.engine.dialects import RedshiftDialect
from lakesift.engine.warehouses import RedshiftSide, WarehouseSide, hash_checks, probe_checks, probe_values
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.redshift import RedshiftSource, column_plan

pytestmark = pytest.mark.skipif(not live.ON, reason="needs a real Redshift: LAKESIFT_TEST_REDSHIFT=1")

D = RedshiftDialect()
FAMILIES = [n.INT, n.DECIMAL, n.FLOAT, n.BOOL, n.TEXT, n.DATE, n.TS, n.TSTZ, n.BLOB]
ROWS = int(os.environ.get("LAKESIFT_LIVE_ROWS", "1000000"))
ALLOW = "--allow-unverified-masking"
runner = CliRunner()


@pytest.fixture(scope="module")
def rs():
    e = live.OnRedshift()
    yield e
    e.close()


@pytest.fixture(autouse=True)
def _no_probe(monkeypatch, request):
    if live.NO_PROBE and "probe" not in request.node.name:
        monkeypatch.setattr(WarehouseSide, "probe", lambda self, families: None)


def _parquet(path, sql):
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


def _spec(rs, table):
    return f"redshift:{rs.table(table)}"


def _cli(*args, env=None):
    r = runner.invoke(app, [*map(str, args)], env={"COLUMNS": "1000", **(env or {})})
    for s in live._secrets:
        assert not s or s not in r.stdout + r.stderr, "an address or a password was printed"
    return r.exit_code, r.stdout, r.stderr


# -- what the service answers, kept whether or not a test needs it --------------------------------


def test_survey(rs):
    """Raw answers. Only the connection can fail here."""
    t = rs.table("survey")
    made = rs.conn.try_(f"CREATE TABLE {t} (i integer, v varchar(20), c char(4), x varchar(max), b varbyte(1000), "
                        "b0 varbyte, n numeric(38,10), ti time, tz timetz, ts timestamp, tt timestamptz, "
                        "r real, f float8, bo boolean, s super, ci varchar(20) collate case_insensitive)")
    live.note("create survey", answer=made)
    rs.conn.try_(f"INSERT INTO {t} (i, v, c, ci) VALUES (1, 'a', 'ab', 'X')")
    nan, sub = "CAST('NaN' AS FLOAT8)", "CAST('{}' AS {})"
    for name, sql in {
        "version": "SELECT version()",
        "db_collation": "SELECT db_collation()",
        "settings": "SELECT current_setting('timezone'), current_setting('enable_result_cache_for_session'), "
                    "current_setting('enable_case_sensitive_identifier')",
        "types": "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = "
                 f"'{t}'::regclass AND attnum > 0 ORDER BY attnum",
        "plan": f"EXPLAIN SELECT * FROM {t}",
        "user": "SELECT superuser, user_is_member_of(current_user, 'sys:secadmin') FROM svv_user_info "
                "WHERE user_name = current_user",
        "masking columns": "SELECT * FROM svv_attached_masking_policy LIMIT 1",
        "nan, leader": f"SELECT {nan} = {nan}, {nan} <> {nan}, {nan} > 1",
        "nan, compute": f"SELECT x = x, x <> x, x > 1 FROM (SELECT i * {nan} AS x FROM {t}) q",
        "strtol": "SELECT STRTOL('ffffffff', 16), STRTOL('7fffffffffffffff', 16)",
        "strtol too big": "SELECT STRTOL('ffffffffffffffff', 16)",
        "smallest double": f"SELECT {sub.format('2.3e-308', 'FLOAT8')}",
        "subnormal double": f"SELECT {sub.format('4.9e-324', 'FLOAT8')}",
        "subnormal real": f"SELECT {sub.format('1e-40', 'REAL')}",
        "char padding": f"SELECT LENGTH(c), OCTET_LENGTH(c), c = 'ab  ', MD5(c), MD5('ab') FROM {t}",
        "trailing space": "SELECT 'a'::varchar = 'a '::varchar",
        "case-insensitive column": f"SELECT ci = 'x', MD5(ci) = MD5('X'), MD5(ci) = MD5('x') FROM {t}",
        "backslash": "SELECT LENGTH('a\\\\b')",
        "date range": "SELECT DATE '0001-01-01', DATEDIFF(day, DATE '1970-01-01', DATE '0001-01-01')",
    }.items():
        live.note(name, answer=rs.conn.try_(sql))


# -- the self-check, value by value -----------------------------------------------------------------


def _ask(conn, exprs, source):
    """One answer per expression, or the error: first all at once, then one by one."""
    got = conn.try_(f"SELECT {', '.join(f'{x} AS r{i}' for i, x in enumerate(exprs))} FROM {source}")
    if not isinstance(got, str):
        return list(got[0])
    if len(exprs) == 1:
        return [got]
    half = len(exprs) // 2
    return _ask(conn, exprs[:half], source) + _ask(conn, exprs[half:], source)


@pytest.mark.parametrize("where", ["constants", "compute nodes"])
@pytest.mark.parametrize("family", ["hash", *FAMILIES])
def test_probe_every_value(rs, family, where):
    """Each value of lake-sift's self-check, as it is asked (constants, which the leader node may
    work out alone) and read from a stored table, which only compute nodes do."""
    checks = hash_checks(D) if family == "hash" else probe_checks(D, family)
    if family == n.TEXT:
        assert probe_values(D, family)
    bad, kept = [], 0
    for start in range(0, len(checks), 40):
        part = checks[start:start + 40]
        literals = list(dict.fromkeys(lit for lit, _, _ in part))
        inner = f"SELECT {', '.join(f'{lit} AS v{i}' for i, lit in enumerate(literals))}"
        if where == "constants":
            source = f"({inner}) p"
        else:
            name = rs.table(f"probe_{family}_{start}")
            # CREATE TABLE AS takes a NULL for text, so the NULLs follow in a second statement.
            null, end = "(CASE WHEN 1 = 0 THEN ", " END)"
            typed = [lit[len(null):-len(end)] if lit.startswith(null) else lit for lit in literals]
            made = rs.conn.try_(f"CREATE TABLE {name} AS SELECT "
                                + ", ".join(f"{lit} AS v{i}" for i, lit in enumerate(typed)))
            for i, lit in enumerate(literals):
                if lit.startswith(null) and not isinstance(made, str):
                    made = rs.conn.try_(f"UPDATE {name} SET v{i} = NULL")
            if isinstance(made, str):
                live.note("probe table not made", family=family, error=made)
                bad.append(("CREATE TABLE AS", None, made))
                continue
            source, kept = f"{name} p", kept + 1
        exprs = [x.replace("{v}", f"v{literals.index(lit)}") for lit, x, _ in part]
        for (lit, expr, want), got in zip(part, _ask(rs.conn, exprs, source)):
            if got != want:
                bad.append((lit, want, got))
                live.note("probe differs", family=family, where=where, literal=lit, expression=expr,
                          want=want, got=got)
    live.note("probe", family=family, where=where, checks=len(checks), differ=len(bad))
    assert not bad


def test_probe_as_a_comparison_runs_it(rs):
    rs.load("one", ["k"], ["bigint"], [[1]])
    src = RedshiftSource("one", schema=rs.schema)
    try:
        src.side().probe(set(FAMILIES))
    finally:
        src.close()


# -- equal, one cell changed, a million rows ------------------------------------------------------

_BIG = ["id", "v", "t", "f", "d", "ts", "b"]


@pytest.fixture(scope="module")
def big(rs, tmp_path_factory):
    """The same rows made by Redshift and by DuckDB, and a file with one cell changed."""
    digits = rs.table("digits")
    rs.execute(f"CREATE TABLE {digits} (i integer)")
    rs.execute(f"INSERT INTO {digits} VALUES " + ", ".join(f"({i})" for i in range(10)))
    places = len(str(ROWS)) - 1
    assert ROWS == 10**places
    num = " + ".join(f"{10**p} * d{p}.i" for p in range(places))
    crossed = " CROSS JOIN ".join(f"{digits} d{p}" for p in range(places))
    rs.execute(f"CREATE TABLE {rs.table('big')} (id bigint, v numeric(12,2), t varchar(40), f float8, d date, "
               "ts timestamp, b boolean)")
    rs.execute(f"INSERT INTO {rs.table('big')} SELECT i, CAST(CAST(i % 100000 AS VARCHAR(20)) || '.25' AS "
               "NUMERIC(12,2)), 'row ' || CAST(i AS VARCHAR(20)), CAST(i AS FLOAT8) / 8, DATE '2020-01-01' + "
               "CAST(i % 1000 AS INTEGER), CAST(DATE '2020-01-01' + CAST(i % 1000 AS INTEGER) AS TIMESTAMP), "
               f"i % 3 = 0 FROM (SELECT {num} AS i FROM {crossed}) q")
    dir_ = tmp_path_factory.mktemp("big")
    sql = ("SELECT i AS id, CAST(CAST(i % 100000 AS VARCHAR) || '.25' AS DECIMAL(12,2)) AS v, {t} AS t, "
           "i::DOUBLE / 8 AS f, DATE '2020-01-01' + CAST(i % 1000 AS INTEGER) AS d, "
           "CAST(DATE '2020-01-01' + CAST(i % 1000 AS INTEGER) AS TIMESTAMP) AS ts, i % 3 = 0 AS b "
           f"FROM range({ROWS}) r(i)")
    same = _parquet(dir_ / "same.parquet", sql.format(t="'row ' || i"))
    one = _parquet(dir_ / "one.parquet", sql.format(t=f"CASE WHEN i = {ROWS // 2} THEN 'row x' ELSE 'row ' || i END"))
    return same, one


def _timed(*args):
    """A separate process, as people run it: exit code, report, stderr, seconds."""
    start = time.monotonic()
    p = subprocess.run([sys.executable, "-m", "lakesift.cli", *map(str, args), "--json"], capture_output=True,
                       text=True, timeout=900, encoding="utf-8")
    took = round(time.monotonic() - start, 1)
    return p.returncode, json.loads(p.stdout) if p.stdout.strip() else None, p.stderr, took


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_big_table(rs, big, engine):
    if live.NO_PROBE:
        pytest.skip("runs in a process of its own, where the failed self-check refuses")
    same, one = big
    for file, want, cells in ((same, 0, []), (one, 1, [(ROWS // 2, "t")])):
        code, j, err, took = _timed(_spec(rs, "big"), file, "-k", "id", "--engine", engine)
        live.note("big", rows=ROWS, engine=engine, exit=code, seconds=took, error=live.scrub(err)[-600:],
                  rows_read=j and j["engine"]["database"]["left"]["rows_read"],
                  buckets=j and j["engine"].get("buckets"))
        assert code == want, live.scrub(err)
        assert j["engine"]["used"] == engine and j["not_verified"] == []
        assert [(c["key"]["id"], c["column"]) for c in j["changed_cells"]] == cells
        assert j["summary"]["added"] == j["summary"]["removed"] == 0


def test_two_redshift_tables(rs, big):
    if live.NO_PROBE:
        pytest.skip("runs in a process of its own, where the failed self-check refuses")
    a, b = rs.table("big"), rs.table("big2")
    rs.execute(f"CREATE TABLE {b} AS SELECT * FROM {a}")
    for want in (0, 1):
        code, j, err, took = _timed(f"redshift:{a}", f"redshift:{b}", "-k", "id")
        live.note("redshift against redshift", rows=ROWS, exit=code, seconds=took, error=live.scrub(err)[-600:])
        assert code == want, live.scrub(err)
        if want:
            assert [(c["key"]["id"], c["column"]) for c in j["changed_cells"]] == [(7, "v")]
        rs.execute(f"UPDATE {b} SET v = v + 0.01 WHERE id = 7")


# -- types and names --------------------------------------------------------------------------------


def test_types_are_named_as_documented(rs):
    """format_type() decides which rule a column gets; a type it names otherwise is refused."""
    types = {"smallint": "smallint", "integer": "integer", "bigint": "bigint", "numeric(38,10)": "numeric(38,10)",
             "real": "real", "float8": "double precision", "boolean": "boolean", "char(4)": "character(4)",
             "varchar(20)": "character varying(20)", "varchar(max)": "character varying(65535)",
             "text": "character varying(256)", "date": "date", "timestamp": "timestamp without time zone",
             "timestamptz": "timestamp with time zone", "time": "time without time zone",
             "varbyte(1000)": "binary varying(1000)"}
    rs.execute(f"CREATE TABLE {rs.table('types')} ("
               + ", ".join(f"c{i} {t}" for i, t in enumerate(types)) + ")")
    src = RedshiftSource("types", schema=rs.schema)
    try:
        reads = src.column_reads()
    finally:
        src.close()
    got = dict(zip(types, [r.db_type for r in reads]))
    live.note("format_type", got=got, refused=[r.db_type for r in reads if not r.exact])
    assert all(r.exact for r in reads), got
    if not live.STANDIN:
        assert got == types
    assert [r.duck_type for r in reads] == [
        column_plan("c", t).duck_type for t in (types if not live.STANDIN else got).values()]


def test_the_longest_text_and_binary(rs, tmp_path):
    text, blob = "x" * 65535, bytes(range(250)) * 4
    rs.load("long", ["k", "s", "b"], ["bigint", "character varying(65535)", "varbyte(1000)"],
            [[1, text, blob], [2, text, blob], [3, text, b""]])
    path = _parquet(tmp_path / "r.parquet", " UNION ALL ".join(
        f"SELECT {k}::BIGINT AS k, repeat('x', 65534) || '{last}' AS s, unhex('{b.hex()}') AS b"
        for k, last, b in ((1, "x", blob), (2, "y", blob), (3, "x", b"\x00"))))
    for engine in ("bucket", "sql"):
        code, out, err = _cli(_spec(rs, "long"), path, "-k", "k", "--json", "--engine", engine)
        live.note("longest text", engine=engine, exit=code, error=live.scrub(err)[-400:])
        assert code == 1, err
        assert sorted((c["key"]["k"], c["column"]) for c in json.loads(out)["changed_cells"]) == [(2, "s"), (3, "b")]


def test_names_in_upper_case(rs, tmp_path):
    rs.load("Mixed Case", ["Key", "Val"], ["bigint", "integer"], [[1, 5], [2, 6]])
    path = _parquet(tmp_path / "r.parquet", 'SELECT * FROM (VALUES (1::BIGINT, 5), (2, 7)) t("Key", "Val")')
    code, out, err = _cli(_spec(rs, "Mixed Case"), path, "-k", "Key", "--json")
    live.note("upper case names", exit=code, error=live.scrub(err)[-400:])
    assert code == 1, err
    assert [(c["key"]["Key"], c["column"]) for c in json.loads(out)["changed_cells"]] == [(2, "Val")]


@pytest.mark.parametrize("engine", ["bucket", "sql"])
def test_case_insensitive_columns_hide_nothing(rs, tmp_path, engine):
    rs.execute(f"DROP TABLE IF EXISTS {rs.table('ci')}")
    rs.execute(f"CREATE TABLE {rs.table('ci')} (k varchar(20) collate case_insensitive, "
               "v varchar(20) collate case_insensitive)")
    rs.execute(f"INSERT INTO {rs.table('ci')} VALUES ('x', 'a'), ('X', 'same')")
    path = _parquet(tmp_path / "r.parquet", "SELECT * FROM (VALUES ('x', 'A'), ('X', 'same')) t(k, v)")
    code, out, err = _cli(_spec(rs, "ci"), path, "-k", "k", "--json", "--engine", engine)
    live.note("case-insensitive columns", engine=engine, exit=code, error=live.scrub(err)[-400:])
    assert code == 1, err
    j = json.loads(out)
    assert [(c["key"]["k"], c["column"]) for c in j["changed_cells"]] == [("x", "v")]
    assert j["summary"]["added"] == j["summary"]["removed"] == 0


def test_a_case_insensitive_database_is_refused(rs, tmp_path):
    made = rs.conn.try_("CREATE DATABASE lsr_ci COLLATE CASE_INSENSITIVE")
    live.note("case-insensitive database", made=made)
    assert not isinstance(made, str), made
    other = live.Connection(database="lsr_ci")
    try:
        other.execute("CREATE TABLE public.t (k bigint)")
        live.note("its collation", answer=other.try_("SELECT db_collation()"))
    finally:
        other.close()
    path = _parquet(tmp_path / "r.parquet", "SELECT 1::BIGINT AS k WHERE false")
    code, _, err = _cli("redshift:public.t", path, "-k", "k", env={"REDSHIFT_DATABASE": "lsr_ci"})
    assert code == 2 and "without case" in " ".join(err.split()), err
    rs.conn.try_("DROP DATABASE lsr_ci")


def test_views_are_refused(rs, tmp_path):
    rs.load("base", ["k"], ["bigint"], [[1]])
    path = _parquet(tmp_path / "r.parquet", "SELECT 1::BIGINT AS k")
    for name, ddl in (("v_plain", "CREATE VIEW {} AS SELECT k FROM {}"),
                      ("v_late", "CREATE VIEW {} AS SELECT k FROM {} WITH NO SCHEMA BINDING"),
                      ("v_mat", "CREATE MATERIALIZED VIEW {} AS SELECT k FROM {}")):
        made = rs.conn.try_(ddl.format(rs.table(name), rs.table("base")))
        code, _, err = _cli(_spec(rs, name), path, "-k", "k")
        live.note("view", kind=name, made=made, exit=code, error=live.scrub(err)[-300:])
        assert not isinstance(made, str), made
        assert code == 2, name


# -- locks ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("statement", ["TRUNCATE {}", "DROP TABLE {}"])
def test_the_table_is_held_during_the_read(rs, statement):
    """The first SELECT takes an AccessShareLock that another session's TRUNCATE has to wait for."""
    rs.load("busy", ["k"], ["bigint"], [[1], [2]])
    src = RedshiftSource("busy", schema=rs.schema)
    other = live.Connection()
    done = []

    def change():
        done.append(other.try_(statement.format(rs.table("busy"))))

    thread = threading.Thread(target=change, daemon=True)
    try:
        side = src.side()
        src.column_reads()
        side.begin_pass()
        locks = ("SELECT lock_mode, granted FROM svv_transactions WHERE relation = "
                 f"{int(side._oid)} ORDER BY 1, 2")
        live.note("locks while reading", statement=statement[:8], answer=rs.conn.try_(locks))
        thread.start()
        thread.join(5)
        live.note("locks while the other waits", statement=statement[:8], answer=rs.conn.try_(locks),
                  waited=thread.is_alive(), other=done)
        assert thread.is_alive(), f"it did not wait: {done}"
        assert side.count_rows() == 2
        side.confirm()
    finally:
        src.close()
        if thread.ident:
            thread.join(60)
        other.close()
    assert done == [[]]  # and went on once the read had ended


# -- who may compare ----------------------------------------------------------------------------------


OWN = f"_{os.getpid()}"  # users and policies belong to the whole service, not to a schema


@pytest.fixture(scope="module")
def users(rs):
    """An ordinary user and one with sys:secadmin, and three tables with the same rows: open,
    with a masking policy, and with row-level security."""
    made = {}
    for name in ("lsr_plain", "lsr_secadmin"):
        pw = live.secret("Aa1" + secrets.token_hex(12))
        rs.execute(f"CREATE USER {name}{OWN} PASSWORD '{pw}' SESSION TIMEOUT 600")
        made[name] = {"REDSHIFT_USER": name + OWN, "REDSHIFT_PASSWORD": pw}
    live.note("grant sys:secadmin", answer=rs.conn.try_(f"GRANT ROLE sys:secadmin TO lsr_secadmin{OWN}"))
    for t in ("open", "masked", "rls"):
        rs.load(t, ["k", "v"], ["bigint", "character varying(20)"], [[i, f"value {i}"] for i in range(5)])
    for name in made:
        rs.execute(f'GRANT USAGE ON SCHEMA "{rs.schema}" TO {name}{OWN}')
        for t in ("open", "masked", "rls"):
            rs.execute(f"GRANT SELECT ON {rs.table(t)} TO {name}{OWN}")
    for what, sql in {
        "create masking policy": f"CREATE MASKING POLICY lsr_mask{OWN} WITH (v varchar(20)) USING ('***'::varchar(20))",
        "attach masking policy": f"ATTACH MASKING POLICY lsr_mask{OWN} ON {rs.table('masked')}(v) TO PUBLIC",
        "create rls policy": f"CREATE RLS POLICY lsr_rls{OWN} WITH (k bigint) USING (k < 3)",
        "attach rls policy": f"ATTACH RLS POLICY lsr_rls{OWN} ON {rs.table('rls')} TO PUBLIC",
        "turn rls on": f"ALTER TABLE {rs.table('rls')} ROW LEVEL SECURITY ON",
    }.items():
        made[what] = rs.conn.try_(sql)
        live.note(what, answer=made[what])
    for who in ("admin", "lsr_secadmin", "lsr_plain"):
        env = made.get(who, {})
        login = {"user": env["REDSHIFT_USER"], "password": env["REDSHIFT_PASSWORD"]} if env else {}
        plain = live.Connection(settings=False, **login)  # the service refuses less without them
        for t in ("masked", "rls"):
            live.note("as seen without settings", who=who, table=t,
                      rows=plain.try_(f"SELECT k, v FROM {rs.table(t)} ORDER BY 1"),
                      plan=plain.try_(f"EXPLAIN SELECT * FROM {rs.table(t)}"))
        plain.close()
        c = live.Connection(**login)
        try:
            for t in ("open", "masked", "rls"):
                live.note("as seen", who=who, table=t, rows=c.try_(f"SELECT k, v FROM {rs.table(t)} ORDER BY 1"),
                          plan=c.try_(f"EXPLAIN SELECT * FROM {rs.table(t)}"),
                          verbose=c.try_(f"EXPLAIN VERBOSE SELECT * FROM {rs.table(t)}"))
            live.note("policies seen", who=who, masks=c.try_("SELECT count(*) FROM svv_attached_masking_policy"),
                      user=c.try_("SELECT superuser, user_is_member_of(current_user, 'sys:secadmin') FROM "
                                  "svv_user_info WHERE user_name = current_user"),
                      lock=c.try_("SELECT count(*) FROM svv_transactions WHERE pid = pg_backend_pid()"))
        finally:
            c.close()
    yield made
    for sql in (f"DETACH MASKING POLICY lsr_mask{OWN} ON {rs.table('masked')}(v) FROM PUBLIC",
                f"DROP MASKING POLICY lsr_mask{OWN} CASCADE", f"DROP RLS POLICY lsr_rls{OWN} CASCADE"):
        rs.conn.try_(sql)


def _rows(path, value="'value ' || i", rows="range(5)"):
    return _parquet(path, f"SELECT i AS k, {value} AS v FROM {rows} r(i)")


@pytest.mark.parametrize("flags", [[], [ALLOW]])
@pytest.mark.parametrize("who", ["admin", "lsr_secadmin", "lsr_plain"])
@pytest.mark.parametrize("table", ["open", "masked", "rls"])
def test_who_may_compare_what(rs, users, tmp_path, table, who, flags):
    assert not [v for v in users.values() if isinstance(v, str)], "the policies could not be made"
    env = users.get(who, {})
    shown = {"masked": "'***'"}.get(table, "'value ' || i")
    # What this user would be shown: where that is not the truth, "same" is the wrong answer.
    path = _rows(tmp_path / "r.parquet", shown, "range(3)" if table == "rls" else "range(5)")
    if table == "open" or (table, who) == ("masked", "admin"):
        path = _rows(tmp_path / "r.parquet")
    answers = {}
    for engine, fmt in (("bucket", []), ("bucket", ["--json"]), ("sql", ["--markdown"])):
        code, out, err = _cli(_spec(rs, table), path, "-k", "k", "--engine", engine, *flags, *fmt, env=env)
        answers[(engine, *fmt)] = code
        said = "could not be verified" in " ".join(out.split())
        live.note("access", table=table, who=who, flags=flags, fmt=fmt, engine=engine, exit=code, said=said,
                  error=live.scrub(err)[-300:])
        if code != 2:
            assert said == (who == "lsr_plain"), out
        if fmt == ["--json"] and code != 2:
            assert bool(json.loads(out)["not_verified"]) == (who == "lsr_plain")
    codes = set(answers.values())
    if table == "open":
        assert codes == ({2} if who == "lsr_plain" and not flags else {0})
    elif (table, who, flags) == ("masked", "lsr_plain", [ALLOW]):
        # Redshift does not tell this user; if it does in any way, exit 2 is what we want
        assert codes in ({0}, {2})
    elif table == "rls" and who != "lsr_plain":
        assert codes <= {1, 2}  # refused, or every row seen: never equal to the filtered rows
    else:
        assert codes == {2}


@pytest.mark.parametrize("who", ["lsr_secadmin", "lsr_plain"])
def test_policies_when_the_service_does_not_refuse_by_itself(rs, users, tmp_path, who):
    """The service refuses a protected table while enable_case_sensitive_identifier is not the
    user's default. Made the default, only lake-sift's own checks are left."""
    env = users[who]
    live.note("made the default", who=who,
              answer=rs.conn.try_(f"ALTER USER {who}{OWN} SET enable_case_sensitive_identifier TO true"))
    try:
        for table, shown in (("masked", _rows(tmp_path / "m.parquet", "'***'")),
                             ("rls", _rows(tmp_path / "r.parquet", rows="range(3)"))):
            for flags in ([], [ALLOW]):
                code, out, err = _cli(_spec(rs, table), shown, "-k", "k", *flags, env=env)
                live.note("default setting", who=who, table=table, flags=flags, exit=code,
                          error=live.scrub(err)[-300:])
                if (who, table, flags) == ("lsr_plain", "masked", [ALLOW]):
                    assert code == 2 or "could not be verified" in " ".join(out.split())
                else:
                    assert code == 2, out
    finally:
        rs.conn.try_(f"ALTER USER {who}{OWN} RESET enable_case_sensitive_identifier")


def test_batch_says_what_was_not_verified(rs, users, tmp_path, monkeypatch):
    if live.NO_PROBE:
        pytest.skip("runs in processes of its own, where the failed self-check refuses")
    for k, v in users["lsr_plain"].items():
        monkeypatch.setenv(k, v)
    rs.load("days", ["k", "d"], ["bigint", "date"], [[i, __import__("datetime").date(2026, 1, 1 + i // 2)]
                                                    for i in range(6)])
    rs.execute(f"GRANT SELECT ON {rs.table('days')} TO lsr_plain{OWN}")
    days = _parquet(tmp_path / "days.parquet", "SELECT i AS k, DATE '2026-01-01' + CAST(i // 2 AS INTEGER) AS d "
                                               "FROM range(5) r(i)")
    listing = tmp_path / "t.ini"
    listing.write_text(f"[defaults]\nkey = k\n[open]\nleft = {_spec(rs, 'open')}\nright = "
                       f"{_rows(tmp_path / 'o.parquet')}\nallow-unverified-masking = yes\n"
                       f"[days]\nleft = {_spec(rs, 'days')}\nright = {days}\ngroup-by = d\n"
                       "allow-unverified-masking = yes\n"
                       f"[refused]\nleft = {_spec(rs, 'masked')}\nright = {_rows(tmp_path / 'm.parquet')}\n")
    r = runner.invoke(batch.app, [str(listing), "--json"])
    found = {t["name"]: t for t in json.loads(r.stdout)["tables"]}
    live.note("batch", exit=r.exit_code, tables={k: [t["status"], t["reason"]] for k, t in found.items()})
    assert r.exit_code == 2 and {k: t["status"] for k, t in found.items()} == {
        "open": "equal", "days": "different", "refused": "not_checked"}
    assert found["open"]["not_verified"] and found["days"]["groups"]["differing"] == 1


# -- errors ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("wrong", [
    {"REDSHIFT_PASSWORD": "Wrong1-SENTINEL-77aa"}, {"REDSHIFT_USER": "nobody_here"},
    {"REDSHIFT_DATABASE": "no_such_db"}, {"REDSHIFT_HOST": "no-such-host.invalid"}])
def test_a_refused_connection_says_no_secret(rs, tmp_path, wrong):
    rs.load("one", ["k"], ["bigint"], [[1]])
    path = _parquet(tmp_path / "r.parquet", "SELECT 1::BIGINT AS k")
    for fmt in ([], ["--json", "--show-values"]):
        code, out, err = _cli(_spec(rs, "one"), path, "-k", "k", *fmt, env=wrong)
        live.note("refused connection", wrong=list(wrong), exit=code, error=live.scrub(err)[-400:])
        assert code == 2 and "SENTINEL" not in out + err and "Traceback" not in err


@pytest.mark.parametrize("when", ["the count", "the rows", "the last check"])
def test_a_session_that_ends_during_the_read_is_an_error(rs, tmp_path, monkeypatch, when):
    rs.load("cut", ["k"], ["bigint"], [[i] for i in range(50)])
    path = _parquet(tmp_path / "r.parquet", "SELECT i AS k FROM range(50) r(i)")
    name = {"the count": "count_rows", "the rows": "_stream", "the last check": "confirm"}[when]
    real = getattr(RedshiftSide, name)

    def cut(self, *a, **kw):
        pid = self._query("SELECT pg_backend_pid()")[0][0]
        live.note("session ended", when=when, answer=rs.conn.try_(f"SELECT pg_terminate_backend({int(pid)})"))
        time.sleep(1)
        return real(self, *a, **kw)

    monkeypatch.setattr(RedshiftSide, name, cut)
    code, out, err = _cli(_spec(rs, "cut"), path, "-k", "k", "--engine", "sql")
    live.note("after it ended", when=when, exit=code, error=live.scrub(err)[-400:])
    assert code == 2, out


def test_schema_only_and_a_refused_type(rs, tmp_path):
    rs.execute(f"CREATE TABLE {rs.table('sup')} (k bigint, s super)")
    path = _parquet(tmp_path / "r.parquet", "SELECT 1::BIGINT AS k, 'a' AS s WHERE false")
    with pytest.raises(DiffError, match="'s'"):
        diff(RedshiftSource("sup", schema=rs.schema), ParquetSource(path), key=["k"])
    assert _cli(_spec(rs, "sup"), path, "--schema-only")[0] == 1
    code, out, err = _cli(_spec(rs, "sup"), path, "-k", "k", "-x", "s", "--json")
    assert code == 1, err  # left out of the comparison, and still another type
    j = json.loads(out)
    assert [c["column"] for c in j["schema_changes"]] == ["s"] and j["summary"]["changed_cells"] == 0
