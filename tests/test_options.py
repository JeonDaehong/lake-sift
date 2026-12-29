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
"""Options that leave rows, columns or differences out (`lakesift.options`): random tables checked
against a plain Python model for both engines, files and PostgreSQL; that every output counts what
was left out; and that nothing compared is never "equal".

LAKESIFT_OPTION_SEEDS sets the number of random tables.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import re

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import ParquetSource, diff
from lakesift.cli import app
from lakesift.options import canonical_json, parse_cutoff, same_json

SEEDS = int(os.environ.get("LAKESIFT_OPTION_SEEDS", "40"))
runner = CliRunner()
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
OUTPUTS = [[], ["--summary"], ["--markdown"], ["--markdown", "--summary"], ["--json"]]
T0 = dt.datetime(2024, 1, 1)


def _parquet(path, sql: str) -> str:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"COPY ({sql}) TO '{path}' (FORMAT parquet)")
    con.close()
    return str(path)


def _run(*args):
    r = runner.invoke(app, [*map(str, args)], env={"COLUMNS": "1000"})  # one item, one line
    return r.exit_code, _ANSI.sub("", r.stdout), _ANSI.sub("", r.stderr)


def _flat(text: str) -> str:
    return " ".join(text.replace("\\", "").split())


def _pair(tmp_path, left: str, right: str) -> tuple[str, str]:
    return _parquet(tmp_path / "l.parquet", left), _parquet(tmp_path / "r.parquet", right)


def _json(*args, code):
    got, out, err = _run(*args, "--json")
    assert got == code, (out, err)
    return json.loads(out)


def _left(j, option, what):
    return [i for i in j["left_out"] if i["option"] == option and i["what"] == what]


# --- the random oracle ------------------------------------------------------------------------

# A pair of JSON texts of the same number is the same value written differently.
JSONS = [("{}", "{ }"), ('{"a": 1, "b": [1, 2]}', '{"b":[1,2],"a":1}'), ('{"a":1}', '{"a":1.0}'),
         ("[1,2]", "[2,1]"), ("not json", "not  json"), ('{"x":{"q":"a b","p":null}}', '{ "x" : {"p":null,"q":"a b"} }')]
SAME_JSON = {0, 1, 5}
DELETED = {"BOOLEAN": (False, True), "INTEGER": (0, 1), "VARCHAR": ("false", "True")}


def _tables(seed):
    """(options, left rows, right rows, column types per side). The left is a source table, the
    right a copy that may hold every version of a row."""
    rng = random.Random(seed)
    o = {n: rng.random() < 0.6 for n in ("rename", "json", "latest", "deleted", "changed", "tolerance", "exclude")}
    o["cutoff"] = T0 + dt.timedelta(minutes=rng.choice([-1, 30, 50, 58, 90]))
    dtype = rng.choice(list(DELETED))
    no, yes = DELETED[dtype]
    left, right = [], []
    versions = 0
    for k in range(rng.choice([0, 1, 3, 30])):
        row = {"k": f"k{k}", "a": rng.randint(0, 3), "j": rng.choice(JSONS)[0], "x_1": rng.randint(0, 1),
               "at": T0 + dt.timedelta(minutes=rng.randint(0, 60))}
        if rng.random() < 0.05:
            row["at"] = None
        if rng.random() < 0.9:
            left.append(row)
        if rng.random() < 0.1:
            continue
        copy = dict(row)
        roll = rng.random()
        if roll < 0.15:
            copy["a"] += rng.randint(1, 2)
        elif roll < 0.4:
            i = next(i for i, p in enumerate(JSONS) if row["j"] in p)
            copy["j"] = JSONS[i][1]
        elif roll < 0.5:
            copy["j"] = rng.choice(JSONS)[1]
        elif roll < 0.6:
            copy["x_1"] += 1
        gone = o["deleted"] and rng.random() < 0.15
        copy.update(lsn=100, op=yes if gone else no if rng.random() < 0.9 else None)
        right.append(copy)
        if o["latest"]:
            for i in range(rng.choice([0, 0, 1, 2])):
                versions += 1
                right.append({**copy, "a": copy["a"] + 1, "lsn": 10 + i, "op": rng.choice([yes, no, None])})
    if o["latest"] and right and rng.random() < 0.1:
        o["tie"] = True
        right.append(dict(rng.choice([r for r in right if r["lsn"] == 100])))
    rng.shuffle(right)
    types = {"k": "VARCHAR", "a": "INTEGER", "j": "VARCHAR", "x_1": "INTEGER", "at": "TIMESTAMP"}
    return o, left, right, types, {**types, "lsn": "BIGINT", "op": dtype}, yes


def _literal(v, t):
    if v is None:
        return f"CAST(NULL AS {t})"
    return f"CAST('{v}' AS {t})"


def _sql(rows, types, names=None):
    names = names or {}
    sel = [f"SELECT {', '.join(f'{_literal(r[c], t)} AS {names.get(c, c)}' for c, t in types.items())}" for r in rows]
    return " UNION ALL ".join(sel) or (
        "SELECT " + ", ".join(f"CAST(NULL AS {t}) AS {names.get(c, c)}" for c, t in types.items()) + " WHERE FALSE")


def _args(o):
    out = ["-k", "k"]
    out += ["--rename", "a_old=a"] if o["rename"] else []
    out += ["--json-columns", "j"] if o["json"] else []
    out += ["--latest-by", "lsn"] if o["latest"] else []
    out += ["--deleted-flag", "op"] if o["deleted"] else []
    out += ["--changed-after", f"at={o['cutoff'].isoformat()}Z"] if o["changed"] else []
    out += ["--tolerance", "1"] if o["tolerance"] else []
    out += ["--exclude", "x_*"] if o["exclude"] else []
    return out


def _want(o, left, right, yes):
    """The result by the documented rules: None for exit 2, else a dict."""
    if o.get("tie"):
        return None
    late = {r["k"] for r in left if o["changed"] and r["at"] is not None and r["at"] > o["cutoff"]}
    superseded = deleted = 0
    if o["latest"]:
        best = {}
        for r in right:
            if r["k"] not in best or r["lsn"] > best[r["k"]]["lsn"]:
                best[r["k"]] = r
        superseded, right = len(right) - len(best), list(best.values())
    if o["deleted"]:
        alive = [r for r in right if r["op"] != yes]
        deleted, right = len(right) - len(alive), alive
    ls, rs = {r["k"]: r for r in left}, {r["k"]: r for r in right}

    def cells(k):
        out, evened = [], {"json": 0, "tolerance": 0}
        for c in ("a", "j", "x_1", "at"):
            x, y = ls[k][c], rs[k][c]
            if x == y or (c == "x_1" and o["exclude"]):
                continue
            pair = next((i for i, p in enumerate(JSONS) if {x, y} == set(p)), None)
            if c == "j" and o["json"] and pair in SAME_JSON:
                evened["json"] += 1
            elif c in ("a", "x_1") and o["tolerance"] and abs(x - y) <= 1:
                evened["tolerance"] += 1
            else:
                out.append((k, c))
        return out, evened

    w = {"superseded": superseded, "deleted": deleted, "late": len(late),
         "aside": (len(late & set(ls)), len(late & set(rs))), "json": 0, "tolerance": 0,
         "late_keys": {}, "removed": set(), "added": set(), "cells": []}
    for k in set(ls) | set(rs):
        status = "only_left" if k not in rs else "only_right" if k not in ls else None
        found, evened = cells(k) if status is None else ([], {"json": 0, "tolerance": 0})
        if k in late:
            status = status or ("changed" if found else None)
            if status:
                w["late_keys"][k] = status
            continue
        if status:
            w["removed" if status == "only_left" else "added"].add(k)
        w["cells"] += found
        w["json"] += evened["json"]
        w["tolerance"] += evened["tolerance"]
    left_out = superseded + deleted + sum(w["aside"])
    if left_out and not (set(ls) | set(rs)) - late:
        return None
    return w


def _check(j, o, w):
    def one(option, what, side=None):
        found = [i for i in _left(j, option, what) if side is None or i["side"] == side]
        assert len(found) == 1, (option, what, j["left_out"])
        return found[0]["count"]

    assert {r["k"] for r in j["removed"]} == w["removed"]
    assert {r["k"] for r in j["added"]} == w["added"]
    assert sorted((c["key"]["k"], c["column"]) for c in j["changed_cells"]) == sorted(w["cells"])
    assert j["summary"]["changed_cells"] == len(w["cells"])
    assert {k["key"]["k"]: k["status"] for k in j["changed_after"]} == w["late_keys"]
    if o["latest"]:
        assert one("--latest-by", "superseded_rows") == w["superseded"]
    if o["deleted"]:
        assert one("--deleted-flag", "deleted_rows") == w["deleted"]
    if o["changed"]:
        assert one("--changed-after", "keys") == w["late"]
        assert (one("--changed-after", "set_aside_rows", "left"),
                one("--changed-after", "set_aside_rows", "right")) == w["aside"]
        assert one("--changed-after", "differing_keys") == len(w["late_keys"])
    if o["json"]:
        assert one("--json-columns", "cells") == w["json"]
    if o["tolerance"]:
        assert one("--tolerance", "cells") == w["tolerance"]
    if o["exclude"]:
        assert one("--exclude", "columns") == 1
    if not any(o[n] for n in ("rename", "json", "latest", "deleted", "changed", "tolerance", "exclude")):
        assert j["left_out"] == []


def _compare(specs, o, left, right, yes):
    """Both engines against the model, and against each other in every output."""
    dup = not o["latest"] and len({r["k"] for r in right}) < len(right)
    assert not dup
    w = _want(o, left, right, yes)
    # the copy's own columns are a schema change unless an option uses them
    schema = [c for c, on in (("lsn", o["latest"]), ("op", o["deleted"])) if not on]
    found = {}
    for engine in ("sql", "bucket"):
        for fmt in OUTPUTS:
            code, out, err = _run(*specs, *_args(o), *fmt, "--engine", engine)
            if w is None:
                assert code == 2 and "error" in err, (out, err)
                continue
            differ = bool(schema or w["removed"] or w["added"] or w["cells"])
            assert code == int(differ), (out, err)
            if fmt == ["--json"]:
                j = json.loads(out)
                _check(j, o, w)
                assert [c["column"] for c in j["schema_changes"]] == schema
                found[engine] = j
            else:
                # With PostgreSQL the bucket engine says which explanations it could not look for.
                found[(engine, *fmt)] = sorted(
                    x for x in out.splitlines() if x and "explanations not looked for" not in x.lower())
    if w is None:
        return None
    for fmt in OUTPUTS[:-1]:
        assert found[("sql", *fmt)] == found[("bucket", *fmt)]
        text = _flat("\n".join(found[("sql", *fmt)]))
        for item in found["sql"]["left_out"]:
            assert _flat(item["text"]) in text
    assert found["sql"]["left_out"] == found["bucket"]["left_out"]
    return found["bucket"]["engine"]


@pytest.mark.parametrize("seed", range(SEEDS))
def test_options_match_a_model_in_python(seed, tmp_path, monkeypatch):
    o, left, right, lt, rt, yes = _tables(seed)
    monkeypatch.setattr(core, "_BUCKET_ROWS", random.Random(seed).choice([1, 2, 5]))
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", random.Random(seed).choice([0.3, 1.0]))
    specs = _pair(tmp_path, _sql(left, lt, {"a": "a_old"} if o["rename"] else {}), _sql(right, rt))
    engine = _compare(specs, o, left, right, yes)
    assert engine is None or engine["used"] == "bucket"


def test_the_random_tables_cover_the_cases():
    seen = {"error": 0, "late": 0, "superseded": 0, "deleted": 0, "json": 0, "tolerance": 0, "equal": 0}
    for seed in range(200):
        o, left, right, _, _, yes = _tables(seed)
        w = _want(o, left, right, yes)
        if w is None:
            seen["error"] += 1
            continue
        for n in ("superseded", "deleted", "json", "tolerance"):
            seen[n] += bool(w[n])
        seen["late"] += bool(w["late_keys"])
        seen["equal"] += not (w["removed"] or w["added"] or w["cells"])
    assert all(n >= 5 for n in seen.values()), seen


# --- PostgreSQL -------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def server():
    from engine_support import start_postgres

    srv, uri = start_postgres()
    yield uri


@pytest.fixture()
def pg(server, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    from engine_support import pg_env

    for k, v in pg_env(server).items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(core, "_BUCKET_ROWS", 1)
    with psycopg.connect(server, autocommit=True) as conn:
        yield conn


PG = {"VARCHAR": "text", "INTEGER": "integer", "BIGINT": "bigint", "TIMESTAMP": "timestamp", "BOOLEAN": "boolean"}


def _pg_table(conn, name, rows, types, names=None):
    names = names or {}
    conn.execute(f"DROP TABLE IF EXISTS {name}")
    conn.execute(f"CREATE TABLE {name} ({', '.join(f'{names.get(c, c)} {PG[t]}' for c, t in types.items())})")
    for r in rows:
        conn.execute(f"INSERT INTO {name} VALUES ({', '.join(['%s'] * len(types))})", [r[c] for c in types])
    return f"postgres:{name}"


@pytest.mark.parametrize("sides", ["left", "right", "both"])
@pytest.mark.parametrize("seed", range(max(4, SEEDS // 4)))
def test_postgres_gives_the_same(pg, tmp_path, monkeypatch, seed, sides):
    o, left, right, lt, rt, yes = _tables(500 + seed)
    monkeypatch.setattr(core, "_BUCKET_ALL_RATIO", 1.0)
    names = {"a": "a_old"} if o["rename"] else {}
    specs = _pair(tmp_path, _sql(left, lt, names), _sql(right, rt))
    if sides != "right":
        specs = (_pg_table(pg, "op_left", left, lt, names), specs[1])
    if sides != "left":
        specs = (specs[0], _pg_table(pg, "op_right", right, rt))
    engine = _compare(specs, o, left, right, yes)
    if engine is None:
        return
    touched = (sides != "right" and (o["rename"] or o["changed"])
               or sides != "left" and (o["latest"] or o["deleted"] or o["changed"]))
    assert engine["requested"] == "bucket"
    assert engine["used"] == ("sql" if touched else "bucket"), engine
    if touched:
        assert "inside the database" in engine["reason"]


def test_postgres_json_columns_are_read_as_text(pg, tmp_path):
    pg.execute("DROP TABLE IF EXISTS op_json")
    pg.execute("CREATE TABLE op_json (id int, doc jsonb, raw json)")
    pg.execute("""INSERT INTO op_json VALUES (1, '{"b": 1, "a": [1, 2]}', '{"b": 1,  "a": 2}'), (2, '{"a": 1}', '3'),
                  (3, NULL, NULL)""")
    rp = _parquet(tmp_path / "r.parquet", """SELECT * FROM (VALUES (1, '{"a":[1,2],"b":1}', '{"a":2,"b":1}'),
        (2, '{"a":2}', '3'), (3, NULL, NULL)) t(id, doc, raw)""")
    code, _, err = _run("postgres:op_json", rp, "-k", "id")
    assert code == 2 and "jsonb" in err
    for engine in ("auto", "sql"):
        j = _json("postgres:op_json", rp, "-k", "id", "--json-columns", "doc,raw", "--engine", engine, code=1)
        assert j["schema_changes"] == [] and [(c["key"]["id"], c["column"]) for c in j["changed_cells"]] == [(2, "doc")]
        assert _left(j, "--json-columns", "cells")[0]["by_column"] == [
            {"column": "doc", "count": 1}, {"column": "raw", "count": 1}]
    # only a json column may be read that way
    pg.execute("DROP TABLE IF EXISTS op_xml")
    pg.execute("CREATE TABLE op_xml (id int, doc interval)")
    assert _run("postgres:op_xml", rp, "-k", "id", "--json-columns", "doc")[0] == 2


def test_an_empty_database_against_a_copy_with_only_deleted_rows(pg, tmp_path):
    pg.execute("DROP TABLE IF EXISTS op_empty")
    pg.execute("CREATE TABLE op_empty (id int, v int)")
    rp = _parquet(tmp_path / "r.parquet", "SELECT 1 AS id, 1 AS v, TRUE AS gone")
    code, out, err = _run("postgres:op_empty", rp, "-k", "id", "--deleted-flag", "gone")
    assert code == 2 and "nothing was compared" in _flat(err) and out == ""


# --- what is left out is always said ----------------------------------------------------------


SRC = ("SELECT i AS id, i AS v, TIMESTAMP '2024-01-01' + INTERVAL (i) MINUTE AS at FROM range(1, 11) t(i)")


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("fmt", OUTPUTS)
@pytest.mark.parametrize("option,right,said", [
    (["--deleted-flag", "gone"], f"SELECT *, FALSE AS gone FROM ({SRC}) UNION ALL SELECT 99, 1, NULL, TRUE",
     ["1 row on the right marked as deleted", "1 column (gone) only on the right"]),
    (["--latest-by", "n"], f"SELECT *, 2 AS n FROM ({SRC}) UNION ALL SELECT 1, 7, NULL, 1",
     ["1 row on the right replaced by a later one"]),
    (["--changed-after", "at=2024-01-01T00:08"], f"SELECT * REPLACE (least(v, 9) AS v) FROM ({SRC})",
     ["2 keys changed on the left after 2024-01-01T00:08:00Z, set aside", "2 rows on the left set aside",
      "1 key set aside differs (1 changed, 0 only on the left, 0 only on the right)"]),
    (["--exclude", "v*"], f"SELECT * REPLACE (CAST(0 AS BIGINT) AS v) FROM ({SRC})", ["1 column (v) not compared"]),
    (["--columns", "at"], f"SELECT * REPLACE (CAST(0 AS BIGINT) AS v) FROM ({SRC})", ["1 column (v) not compared"]),
    (["--tolerance", "1"], f"SELECT * REPLACE (v + 1 AS v) FROM ({SRC})",
     ["10 differing cells counted as equal: v (10)"]),
])
def test_equal_says_what_was_left_out(tmp_path, engine, fmt, option, right, said):
    code, out, err = _run(*_pair(tmp_path, SRC, right), "-k", "id", *option, *fmt, "--engine", engine)
    assert code == 0, (out, err)
    text = " ".join(i["text"] for i in json.loads(out)["left_out"]) if fmt == ["--json"] else _flat(out)
    for s in said:
        assert s in text, out
    if fmt != ["--json"]:
        assert "in what was compared" in text and "datasets are identical" not in text


@pytest.mark.parametrize("fmt", OUTPUTS[:-1])
def test_without_options_nothing_changes(tmp_path, fmt):
    code, out, _ = _run(*_pair(tmp_path, SRC, SRC), "-k", "id", *fmt)
    assert code == 0 and "in what was compared" not in out and "options" not in out
    assert _json(*_pair(tmp_path, SRC, SRC), "-k", "id", code=0)["left_out"] == []


def test_ignore_case_counts_what_it_evens(tmp_path):
    pair = _pair(tmp_path, "SELECT 1 AS id, 'A' AS s", "SELECT 1 AS id, 'a' AS s")
    j = _json(*pair, "-k", "id", "-i", code=0)
    assert _left(j, "--ignore-case", "cells")[0]["by_column"] == [{"column": "s", "count": 1}]


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("fmt", OUTPUTS)
@pytest.mark.parametrize("option,right", [
    (["--deleted-flag", "gone"], "SELECT *, TRUE AS gone FROM ({SRC})"),
    (["--changed-after", "at=2020-01-01"], "SELECT * FROM ({SRC})"),
])
def test_nothing_compared_is_an_error(tmp_path, engine, fmt, option, right):
    left = SRC if option[0] == "--changed-after" else SRC + " LIMIT 0"
    code, out, err = _run(*_pair(tmp_path, left, right.replace("{SRC}", SRC)), "-k", "id", *option, *fmt, "--engine", engine)
    assert code == 2 and out == "" and "nothing was compared" in _flat(err)
    assert "10 rows on the" in _flat(err)


def test_two_empty_tables_are_still_equal(tmp_path):
    pair = _pair(tmp_path, SRC + " LIMIT 0", f"SELECT *, TRUE AS gone FROM ({SRC}) LIMIT 0")
    assert _run(*pair, "-k", "id", "--deleted-flag", "gone")[0] == 0


def test_the_keys_set_aside_are_listed(tmp_path):
    right = f"SELECT * REPLACE (least(v, 8) AS v) FROM ({SRC}) WHERE id <> 10"
    pair = _pair(tmp_path, SRC, right)
    args = [*pair, "-k", "id", "--changed-after", "at=2024-01-01 00:08"]
    j = _json(*args, code=0)
    assert j["changed_after"] == [{"key": {"id": 9}, "status": "changed"}, {"key": {"id": 10}, "status": "only_left"}]
    for fmt in ([], ["--markdown"]):
        out = _run(*args, *fmt)[1]
        assert "[id=9] changed, set aside" in out and "[id=10] only on the left, set aside" in out
        assert "[id=9]" not in _run(*args, *fmt, "--summary")[1]
    assert "... +1 more" in _run(*args, "-n", "1")[1]


# --- refused ----------------------------------------------------------------------------------

L = "SELECT 1 AS id, 'x' AS a, 2 AS b, TIMESTAMP '2024-01-01' AS at, DATE '2024-01-01' AS d, 1.5::DOUBLE AS f"


@pytest.mark.parametrize("option,said", [
    (["--rename", "zz=b"], "the left side has no column 'zz'"),
    (["--rename", "a=zz"], "the right side has no column 'zz'"),
    (["--rename", "a=b"], "already has a column 'b'"),
    (["--rename", "a=B2,b=b2"], "new name of two columns"),
    (["--rename", "a=b", "--rename", "a=f"], "renamed twice"),
    (["--rename", "a=a"], "two different names"),
    (["--rename", "a"], "must be OLD=NEW"),
    (["--rename", ""], "must be OLD=NEW"),
    (["--exclude", "zz*"], "matches no column"),
    (["--exclude", "i?"], "matches no column besides the key"),
    (["--json-columns", "zz"], "has no column 'zz'"),
    (["--json-columns", "b"], "not text"),
    (["--json-columns", "id"], "key column"),
    (["--json-columns", "a,a"], "more than once"),
    (["--json-columns", ","], "needs a column"),
    (["--json-columns", "a", "--exclude", "a"], "--exclude or --columns leaves out"),
    (["--json-columns", "a", "--columns", "b"], "--exclude or --columns leaves out"),
    (["--latest-by", "zz"], "present on neither side"),
    (["--latest-by", "id"], "key columns"),
    (["--latest-by", "a"], "is VARCHAR"),
    (["--latest-by", "f"], "is DOUBLE"),
    (["--latest-by", "b,b"], "more than once"),
    (["--latest-by", ""], "needs a column"),
    (["--deleted-flag", "zz"], "present on neither side"),
    (["--deleted-flag", "id"], "key column"),
    (["--deleted-flag", "at"], "must be BOOLEAN"),
    (["--deleted-flag", "b"], "neither 0 nor 1"),
    (["--deleted-flag", "a"], "neither true nor false"),
    (["--deleted-flag", "a,b"], "needs one column"),
    (["--deleted-flag", "b", "--latest-by", "b"], "both --deleted-flag and --latest-by"),
    (["--changed-after", "zz=2024-01-01"], "has no column 'zz'"),
    (["--changed-after", "d=2024-01-01"], "must be a timestamp"),
    (["--changed-after", "at=yesterday"], "is not a time"),
    (["--changed-after", "at=2024-13-01"], "is not a valid time"),
    (["--changed-after", "at=2024-01-01T00:00:00.1234567"], "at most 6 decimals"),
    (["--changed-after", "2024-01-01"], "must be COLUMN=TIME"),
    (["--changed-after", "at=2024-01-01", "--allow-duplicates"], "cannot be combined with --allow-duplicates"),
])
def test_wrong_options_are_exit_2(tmp_path, option, said):
    code, out, err = _run(*_pair(tmp_path, L, L), "-k", "id", *option)
    assert code == 2 and out == "" and said in _flat(err), err


@pytest.mark.parametrize("mode", ["--schema-only", "--preview"])
@pytest.mark.parametrize("option", [["--rename", "a=b"], ["--json-columns", "a"], ["--latest-by", "b"],
                                    ["--deleted-flag", "b"], ["--changed-after", "at=2024-01-01"]])
def test_modes_without_rows_refuse_them(tmp_path, mode, option):
    code, _, err = _run(*_pair(tmp_path, L, L), "-k", "id", mode, *option)
    assert code == 2 and f"{option[0]} cannot be combined with {mode}" in _flat(err)


@pytest.mark.parametrize("engine", ["sql", "bucket"])
@pytest.mark.parametrize("rows,said", [
    ("(1, 5, 1), (1, 5, 1)", "more than one row with the same highest value"),
    ("(1, 5, 1), (1, 5, 2), (1, 4, 3)", "more than one row with the same highest value"),
    ("(1, 5, 1), (1, NULL, 2)", "a NULL in it"),
    ("(1, 5, 1), (NULL, 5, 2), (NULL, 6, 2)", "NULL in key columns"),
])
def test_latest_by_never_guesses(tmp_path, engine, rows, said):
    pair = _pair(tmp_path, "SELECT 1 AS id, 1 AS v", f"SELECT * FROM (VALUES {rows}) t(id, n, v)")
    code, out, err = _run(*pair, "-k", "id", "--latest-by", "n", "--engine", engine)
    assert code == 2 and out == "" and said in _flat(err), err


def test_a_tie_below_the_latest_row_and_a_lone_null_are_fine(tmp_path):
    pair = _pair(tmp_path, "SELECT * FROM (VALUES (1, 9), (2, 2)) t(id, v)",
                 "SELECT * FROM (VALUES (1, 5, 1), (1, 5, 2), (1, 6, 9), (2, NULL, 2)) t(id, n, v)")
    j = _json(*pair, "-k", "id", "--latest-by", "n", code=0)
    assert _left(j, "--latest-by", "superseded_rows")[0]["count"] == 2


def test_a_second_column_breaks_the_tie(tmp_path):
    pair = _pair(tmp_path, "SELECT 1 AS id, 9 AS v",
                 "SELECT * FROM (VALUES (1, 5, 2, 9), (1, 5, 1, 8), (1, 4, 7, 7)) t(id, n, m, v)")
    assert _run(*pair, "-k", "id", "--latest-by", "n,m")[0] == 0
    assert _run(*pair, "-k", "id", "--latest-by", "n", "-x", "m")[0] == 2


def test_a_key_whose_last_version_is_deleted_is_gone(tmp_path):
    """Dropping deleted rows first would bring the version before the deletion back."""
    pair = _pair(tmp_path, "SELECT 1 AS id, 1 AS v UNION ALL SELECT 2, 2",
                 "SELECT * FROM (VALUES (1, 1, FALSE, 1), (1, 2, TRUE, 1), (2, 1, FALSE, 2)) t(id, n, gone, v)")
    j = _json(*pair, "-k", "id", "--latest-by", "n", "--deleted-flag", "gone", code=1)
    assert j["summary"]["removed"] == 1 and j["removed"] == [{"id": 1}] and j["schema_changes"] == []


def test_renamed_columns(tmp_path):
    pair = _pair(tmp_path, "SELECT 1 AS old_id, 2 AS a, 3 AS b", "SELECT 1 AS id, 3 AS a, 2 AS b")
    j = _json(*pair, "-k", "id", "--rename", "old_id=id,a=b", "--rename", "b=a", code=0)
    assert _left(j, "--rename", "renamed")[0]["columns"][0] == {"left": "old_id", "right": "id"}
    j = _json(*pair, "-k", "id", "--rename", "old_id=id", "--columns", "b", "--show-values", code=1)
    assert j["changed_cells"] == [{"key": {"id": 1}, "column": "b", "old": 3, "new": 2}]
    with diff(*map(ParquetSource, pair), ["id"], rename={"old_id": "id", "a": "b", "b": "a"}) as r:
        assert r.is_empty() and not r.left_something_out()


def test_a_name_with_pattern_characters_is_itself(tmp_path):
    pair = _pair(tmp_path, 'SELECT 1 AS id, 1 AS "a[1]", 1 AS a1', 'SELECT 1 AS id, 2 AS "a[1]", 2 AS a1')
    j = _json(*pair, "-k", "id", "-x", "a[1]", code=1)
    assert j["changed_by_column"] == [{"column": "a1", "count": 1}]
    j = _json(*pair, "-k", "id", "-x", "a?,nowhere", code=1)
    assert _left(j, "--exclude", "columns")[0]["unknown"] == ["nowhere"]


# --- JSON text and times ----------------------------------------------------------------------


@pytest.mark.parametrize("a,b,same", [
    ('{"a":1,"b":2}', ' { "b" : 2 ,\n"a":1 } ', True),
    ('[{"a":1,"b":{"d":1,"c":[]}}]', '[{"b":{"c":[ ],"d":1},"a":1}]', True),
    ("[1,2]", "[2,1]", False),
    ("1", "1.0", False),
    ("12345678901234567890", "12345678901234567891", False),
    ('{"a":"x y"}', '{"a":"xy"}', False),
    ('"\\u0041"', '"A"', False),
    ('{"a":1,"a":2}', '{"a":2,"a":1}', False),
    ('{"\\u0061":1,"a":2}', '{"a":2,"\\u0061":1}', False),
    ("{a:1}", "{a: 1}", False),
    ("[1,]", "[1, ]", False),
    ("[1 2]", "[1  2]", False),
    ("NaN", " NaN", False),
    ("", " ", False),
    ("1 1", "1  1", False),
    ("[" * 300 + "]" * 300, "[" * 300 + " " + "]" * 300, False),
    ("[" * 150 + "]" * 150, "[" * 150 + " " + "]" * 150, True),
])
def test_same_json(a, b, same):
    assert same_json(a, b) is same and same_json(b, a) is same


def test_canonical_json_against_the_json_module():
    rng = random.Random(1)

    def value(d):
        r = rng.random()
        if d > 3 or r < 0.5:
            return rng.choice([None, True, 0, -1.5, 1e300, "", 'q"\\\n', "\u00e9\u2028", "a b"])
        if r < 0.75:
            return [value(d + 1) for _ in range(rng.randint(0, 3))]
        return {rng.choice(["a", "b", "\u00e9", 'x"', " "]): value(d + 1) for _ in range(rng.randint(0, 4))}

    def shuffled(v):
        if isinstance(v, dict):
            items = [(k, shuffled(x)) for k, x in v.items()]
            rng.shuffle(items)
            return dict(items)
        return [shuffled(x) for x in v] if isinstance(v, list) else v

    for _ in range(300):
        v = value(0)
        a, b = json.dumps(v), json.dumps(shuffled(v), indent=rng.choice([None, 2]))
        assert same_json(a, b), (a, b)
        assert canonical_json(a) == json.dumps(v, sort_keys=True, separators=(",", ":"))


def test_the_fast_way_to_compare_json_agrees_with_the_strict_one():
    """Small texts broken and changed at random, so that many pairs are nearly the same."""
    rng = random.Random(2)
    bits = ['"a"', '"b"', '"1"', "1", "1.0", "-0", "01", "1e5", "true", "null", "NaN", "{", "}", "[", "]", ":", ",",
            " ", "\n", "\u00a0", "\t", '"\\u0061"', '"', "\x01"]
    texts = ['{"a":1,"b":[1,"1"]}', '{"b":[1,"1"],"a":1}', '{"a":1,"a":2}', '{"a":2,"a":1}', '{"a":2}', "[1]", '["1"]',
             "1", '"1"', "[]", "{}", "[true]", "[NaN]", "-0", "0", "1.0", "1.00", '{"\\u0061":1}', '{"a":1}', ""]
    for _ in range(3000):
        t = list(rng.choice(texts))
        for _ in range(rng.randint(0, 3)):
            t.insert(rng.randint(0, len(t)), rng.choice(bits))
        texts.append("".join(t))
    same = 0
    for _ in range(60_000):
        a, b = rng.choice(texts[:200]), rng.choice(texts)
        if rng.random() < 0.7:  # the same text with one thing put in
            at = rng.randint(0, len(a))
            b = a[:at] + rng.choice([" ", "\n", *bits]) + a[at:]
        want = canonical_json(a) is not None and canonical_json(a) == canonical_json(b)
        assert same_json(a, b) is want, (a, b)
        same += want and a != b
    assert same > 100


@pytest.mark.parametrize("text,utc", [
    ("2024-01-31", "2024-01-31T00:00:00Z"), ("2024-01-31 09:00", "2024-01-31T09:00:00Z"),
    ("2024-01-31T09:00:00Z", "2024-01-31T09:00:00Z"), ("2024-01-31T09:00:00+09:00", "2024-01-31T00:00:00Z"),
    ("2024-01-31T09:00:00-0130", "2024-01-31T10:30:00Z"), ("2024-01-31T09:00:00.5", "2024-01-31T09:00:00.500000Z"),
    ("1960-01-01", "1960-01-01T00:00:00Z"),
])
def test_cutoff_times(text, utc):
    ns, shown = parse_cutoff(text)
    assert shown == utc
    assert ns == (dt.datetime.fromisoformat(utc[:-1]) - dt.datetime(1970, 1, 1)) // dt.timedelta(microseconds=1) * 1000


def test_the_cutoff_is_exact_to_the_nanosecond(tmp_path):
    left = ("SELECT * FROM (VALUES (1, TIMESTAMP_NS '2024-01-01 00:00:00.000000000'), "
            "(2, TIMESTAMP_NS '2024-01-01 00:00:00.000000001'), (3, NULL)) t(id, \"at\")")
    j = _json(*_pair(tmp_path, left, left), "-k", "id", "--changed-after", "at=2024-01-01", code=0)
    assert _left(j, "--changed-after", "keys")[0]["count"] == 1


def test_the_web_page_says_what_was_left_out(tmp_path):
    from lakesift.web.runner import _diff_payload

    pair = _pair(tmp_path, SRC, f"SELECT * REPLACE (CAST(0 AS BIGINT) AS v) FROM ({SRC})")
    with diff(*map(ParquetSource, pair), ["id"], exclude=["v*"]) as r:
        status, _, detail = _diff_payload(r)
    assert status == "identical" and detail["left_out"] == ["--exclude: 1 column (v) not compared"]
