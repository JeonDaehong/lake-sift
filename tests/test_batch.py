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

"""`lake-sift batch`: many pairs of tables in one run.

* The list: what the file means, and that a file that could be misread compares nothing (exit 2).
* The verdicts: a table is "equal" or "different" only with a whole, sound result; everything else
  (an error, a timeout, a kill, too little memory, an interrupt, garbage) is "not checked", the
  other tables are still compared, and the exit code is 2.
* Processes: none is left, nor any of their temporary files, also when the parent is killed.
* Neither a password nor a cell value reaches a command line or a report.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

import lakesift.batch as batch
from lakesift import ParquetSource, diff
from lakesift._batch_file import parse_tables, shown
from lakesift.core import DiffError

SRC = str(Path(batch.__file__).parents[1])
runner = CliRunner()
posix = pytest.mark.skipif(os.name != "posix", reason="POSIX signals and /proc")
linux = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="reads /proc")


def write(path: Path, ids, v=None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ids = list(ids)
    pq.write_table(pa.table({"id": pa.array(ids, pa.int64()),
                             "v": pa.array([f"v{i}" for i in ids] if v is None else v, pa.string())}), path)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """a/ and b/ with one Parquet file per table, a temp directory of its own, and a list of them."""
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    for name in ("TMPDIR", "TEMP", "TMP"):
        monkeypatch.setenv(name, str(tmp))
    monkeypatch.setattr("tempfile.tempdir", None)
    monkeypatch.chdir(tmp_path)

    class Lake:
        root = tmp_path
        temp = tmp

        def table(self, name, left=range(10), right=range(10), lv=None, rv=None):
            write(tmp_path / "a" / f"{name}.parquet", left, lv)
            write(tmp_path / "b" / f"{name}.parquet", right, rv)

        def listing(self, body, head="left = a/{name}.parquet\nright = b/{name}.parquet\nkey = id\n"):
            path = tmp_path / "tables.ini"
            path.write_text("[defaults]\n" + head + body, encoding="utf-8")
            return str(path)

    return Lake()


def run(path, *args):
    r = runner.invoke(batch.app, [path, "--json", *args])
    return r.exit_code, json.loads(r.stdout) if r.stdout.strip() else None, r


def by_name(report):
    return {t["name"]: t for t in report["tables"]}


# --- the list ---------------------------------------------------------------------------------

HEAD = "[defaults]\nleft = a/{name}\nright = b/{name}\nkey = id\n"


def test_list_defaults_and_overrides():
    ts = parse_tables(HEAD + textwrap.dedent("""\
        exclude = loaded_at
        tolerance = 0.5
        # a comment
        [orders]
        [Order Items]
        key = order_id, line_no
        exclude = a,
            b
            # between
            c*
        rename = x=y, p = q
        changed-after = updated=2026-01-31T09:00:00Z
        [customers]
        right = c/100%/{name}
        exclude =
        tolerance = 0
        allow-empty = yes
        explain = no
    """))
    assert [t.name for t in ts] == ["orders", "Order Items", "customers"]
    a, b, c = ts
    assert (a.left, a.right) == ("a/orders", "b/orders")
    assert a.options == {"key": ["id"], "exclude": ["loaded_at"], "tolerance": 0.5}
    assert b.left == "a/Order Items"
    assert b.options["key"] == ["order_id", "line_no"]
    assert b.options["exclude"] == ["a", "b", "c*"]
    assert b.options["rename"] == [("x", "y"), ("p", "q")]
    assert b.options["changed_after"] == ("updated", "2026-01-31T09:00:00Z")
    assert c.right == "c/100%/customers"
    assert "exclude" not in c.options and c.options["tolerance"] == 0 and c.options["explain"] is False
    assert (a.allow_empty, c.allow_empty) == (None, True)


@pytest.mark.parametrize("text, says", [
    ("", "no table"),
    (HEAD, "no table"),
    (HEAD + "[t]\nkeys = id\n", "unknown option 'keys'"),
    (HEAD + "typo = 1\n[t]\n", "[defaults] unknown option 'typo'"),
    (HEAD + "[t]\n[t]\n", "already exists"),
    (HEAD + "[t]\n[ t ]\n", "[t] is there twice"),
    (HEAD + "[t]\nkey = a\nkey = b\n", "already exists"),
    (HEAD + "[t]\nKey = a\nkey = b\n", "already exists"),
    ("[t]\nleft = a\nright = b\n", "[t] has no key"),
    ("[t]\nkey = id\n", "has no left and no right"),
    (HEAD + "[t]\nkey =\n", "key has no value"),
    (HEAD + "[t]\nexclude =\n", "exclude has no value"),
    (HEAD + "exclude =\n[t]\n", "[defaults] exclude has no value"),
    (HEAD + "[t]\nkey = ,\n", "key needs a column"),
    ("[DEFAULT]\nkey = id\n" + HEAD + "[t]\n", "[DEFAULT]: write [defaults]"),
    ("[Defaults]\nkey = id\n[t]\nleft = a\nright = b\n", "[Defaults]: write [defaults]"),
    (HEAD + "[t] key = other\n", "unknown option '[t] key'"),
    (HEAD + "[t]\nkey: id\n", "parsing errors"),
    ("key = id\n" + HEAD + "[t]\n", "no section headers"),
    # An indented line continues the value above it: what it hides must not go unnoticed.
    (HEAD + "[t]\nkey = id\n  tolerance = 5\n", "'tolerance = 5'"),
    (HEAD + "[t]\nkey = id\n  [other]\n", "'[other]'"),
    (HEAD + "[t]\nkey = id\n\n\n  tolerance = 5\n", "'tolerance = 5'"),
    (HEAD + "[t]\nengine = sql\n  x\n", "engine: the indented line 'x'"),
    (HEAD + "[t]\ntolerance = -1\n", "tolerance must be"),
    (HEAD + "[t]\ntolerance = nan\n", "tolerance must be"),
    (HEAD + "[t]\ntolerance = 0.1 # cents\n", "tolerance must be"),
    (HEAD + "[t]\nengine = spark\n", "engine must be one of"),
    (HEAD + "[t]\nignore-case = maybe\n", "must be yes or no"),
    (HEAD + "[t]\nrename = a\n", "OLD=NEW"),
    (HEAD + "[t]\nrename = a=b, a=c\n", "renamed twice"),
    (HEAD + "[t]\ndeleted-flag = a, b\n", "--deleted-flag"),
    (HEAD + "[t]\nchanged-after = updated=yesterday\n", "is not a time"),
    (HEAD + "[t]\nleft = sql:x.sql\n", "sql: source"),
    # The same pair twice, or a table against itself.
    ("[defaults]\nleft = a/orders\nright = b/orders\nkey = id\n[t]\n[u]\n", "[u] compares the same left and right as [t]"),
    ("[defaults]\nleft = a/x\nright = b/x\nkey = id\n[t]\n[u]\nleft = a/../a/./x\n", "same left and right"),
    ("[defaults]\nleft = postgres:t\nright = b/x\nkey = id\n[t]\n[u]\nleft = postgres:public.t\n", "same left and right"),
    ("[t]\nleft = a/x\nright = a/x\nkey = id\n", "left and right are the same"),
    ("[t]\nleft = delta:a/x\nright = delta:./a/x\nkey = id\n", "left and right are the same"),
])
def test_list_refused(text, says):
    with pytest.raises(DiffError) as e:
        parse_tables(text)
    assert says in str(e.value)


def test_every_problem_is_named_and_nothing_runs(lake, monkeypatch):
    monkeypatch.setattr(batch.subprocess, "Popen", lambda *a, **k: pytest.fail("a table was compared"))
    path = lake.listing("[one]\n[two]\nkyes = x\n[three]\nkey =\n[four]\ntolerence = 1\n")
    code, report, r = run(path)
    assert code == 2 and report is None
    assert "[two] unknown option 'kyes'" in r.stderr and "[four] unknown option 'tolerence'" in r.stderr
    assert "no table was compared" in r.stderr


@pytest.mark.parametrize("data", [None, b"\xff\xfe[\x00t\x00]\x00"])
def test_list_unreadable(tmp_path, data):
    path = tmp_path / "x.ini"
    if data is not None:
        path.write_bytes(data)
    assert run(str(path))[0] == 2


def test_list_from_notepad():
    text = ("\ufeff" + HEAD + "[t]\n").replace("\n", "\r\n").encode()
    assert parse_tables(text.decode("utf-8-sig"))[0].name == "t"


# --- verdicts and exit codes ------------------------------------------------------------------


def test_all_equal(lake):
    for n in ("t1", "t2", "t3"):
        lake.table(n)
    code, report, r = run(lake.listing("[t1]\n[t2]\n[t3]\n"))
    assert code == report["exit_code"] == 0, r.stderr
    assert report["summary"] == {"tables": 3, "equal": 3, "different": 0, "not_checked": 0}
    assert by_name(report)["t2"]["rows"] == {"left": 10, "right": 10}
    assert not list(lake.temp.iterdir())


def test_one_failure_leaves_the_others(lake):
    lake.table("same")
    lake.table("other", rv=["x"] * 10, right=range(1, 11))
    lake.table("dup", left=[1, 1])
    code, report, _ = run(lake.listing("[missing]\n[same]\n[dup]\n[other]\n[nokey]\n"
                                       "left = a/same.parquet\nright = a/other.parquet\nkey = nope\n"))
    t = by_name(report)
    assert code == report["exit_code"] == 2
    assert {n: x["status"] for n, x in t.items()} == {
        "missing": "not_checked", "same": "equal", "dup": "not_checked", "other": "different",
        "nokey": "not_checked"}
    assert "duplicate keys" in t["dup"]["reason"] and "nope" in t["nokey"]["reason"]
    assert t["missing"]["reason"].startswith("error: ")
    assert t["other"]["summary"]["added"] == t["other"]["summary"]["removed"] == 1
    assert t["other"]["summary"]["changed"] == 9
    assert [x["name"] for x in report["tables"]] == ["missing", "same", "dup", "other", "nokey"]


def test_different_is_1(lake):
    lake.table("same")
    lake.table("other", rv=["x"] * 10)
    code, report, _ = run(lake.listing("[same]\n[other]\n"))
    assert code == report["exit_code"] == 1


def test_options_reach_the_comparison(lake):
    lake.table("t", lv=["A"] * 10, rv=["a"] * 10)
    lake.table("u", rv=["x"] * 10)
    lake.table("w", left=[1, 1, 2], right=[2, 1, 1])
    listing = lake.listing("[t]\nignore-case = yes\n[u]\nexclude = v\n[w]\nallow-duplicates = yes\n")
    code, report, _ = run(listing)
    assert code == 0
    t = by_name(report)
    assert t["t"]["left_out"][0]["count"] == 10 and t["u"]["left_out"][0]["columns"] == ["v"]
    text = runner.invoke(batch.app, [listing]).stdout
    assert "--ignore-case: 10 differing cells counted as equal" in text


@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_no_rows(lake, engine):
    lake.table("both", [], [])
    lake.table("right", range(3), [])
    lake.table("left", [], range(3))
    body = f"engine = {engine}\n"
    code, report, _ = run(lake.listing(body + "[both]\n"))
    t = by_name(report)["both"]
    assert (code, t["status"]) == (2, "not_checked") and "0 rows on both sides" in t["reason"]
    code, report, _ = run(lake.listing(body + "[right]\n[left]\n"))
    assert code == 1 and [t["status"] for t in report["tables"]] == ["different"] * 2
    assert run(lake.listing(body + "[both]\nallow-empty = yes\n"))[0] == 0
    assert run(lake.listing(body + "[both]\n"), "--allow-empty")[0] == 0
    assert run(lake.listing(body + "[both]\nallow-empty = no\n"), "--allow-empty")[0] == 2
    # A pair compared by itself is what it was: two empty tables are equal.
    from lakesift.cli import app

    assert runner.invoke(app, ["a/both.parquet", "b/both.parquet", "-k", "id"]).exit_code == 0


def test_no_rows_left_by_options(lake):
    for side in "ab":
        (lake.root / side).mkdir()
        pq.write_table(pa.table({"id": [1, 2], "gone": [True, True]}), lake.root / side / "t.parquet")
    listing = lake.listing("deleted-flag = gone\n[t]\n")
    for args in ((), ("--allow-empty",)):
        code, report, _ = run(listing, *args)
        assert code == 2
        reason = report["tables"][0]["reason"]
        assert "options left out every row" in reason and "--deleted-flag" in reason


def test_empty_with_other_columns_is_different(lake):
    for side, col in (("a", "x"), ("b", "y")):
        (lake.root / side).mkdir()
        pq.write_table(pa.table({"id": pa.array([], pa.int64()), col: pa.array([], pa.int64())}),
                       lake.root / side / "t.parquet")
    code, report, _ = run(lake.listing("[t]\n"))
    assert code == 1 and report["tables"][0]["summary"]["schema_changes"] == 2


def test_row_counts(lake):
    lake.table("t", range(10), range(7))
    for engine in ("sql", "bucket"):
        with diff(ParquetSource("a/t.parquet"), ParquetSource("b/t.parquet"), key=["id"], engine=engine,
                  threads=1) as r:
            assert r.row_counts() == (10, 7)
    with pytest.raises(DiffError):
        diff(ParquetSource("a/t.parquet"), ParquetSource("b/t.parquet"), key=["id"], threads=0)


# --- a process that does not end as it should ---------------------------------------------------


def worker(lake, monkeypatch, code):
    """Replace the comparison of the table "bad" (the others run as always)."""
    script = lake.root / "worker.py"
    real = str(Path(batch.__file__).with_name("_batch_worker.py"))
    script.write_text(textwrap.dedent("""\
        import sys, os, json, time, runpy, signal
        real = %r
        ns = runpy.run_path(real, run_name="w")
        plain = ns["compare"]
        def compare(job):
            if "bad" not in job["left"]:
                return plain(job)
        """) % real + textwrap.indent(textwrap.dedent(code), "    ")
        + "\nns['main'].__globals__['compare'] = compare\nns['main']()\n", encoding="utf-8")
    popen = subprocess.Popen
    monkeypatch.setattr(batch.subprocess, "Popen",
                        lambda args, **k: popen([args[0], str(script)], **k))


OK = ('{"status": "equal", "rows": {"left": 1, "right": 1}, "summary": {"added": 0, "removed": 0, '
      '"changed": 0, "changed_cells": 0, "schema_changes": 0}}')


@pytest.mark.parametrize("code, says", [
    ("os._exit(0)", "ended without a result (exit code 0)"),
    ("os._exit(1)", "ended without a result (exit code 1)"),
    ("raise SystemExit(0)", "error: "),
    ("raise MemoryError()", "error: MemoryError"),
    ("return {}", "does not add up"),
    ("return {'status': 'equal'}", "does not add up"),
    ("return {'status': 'fine'}", "does not add up"),
    (f"return {{**json.loads({OK!r}), 'rows': {{'left': 1, 'right': 2}}}}", "does not add up"),
    (f"r = json.loads({OK!r}); r['summary']['added'] = 1; return r", "does not add up"),
    (f"r = json.loads({OK!r}); r['summary']['added'] = None; return r", "does not add up"),
    (f"return {{**json.loads({OK!r}), 'status': 'different'}}", "does not add up"),
    (f"return {{**json.loads({OK!r}), 'id': 99}}", "ended without a result"),
    pytest.param("os.kill(os.getpid(), signal.SIGKILL)", "killed (SIGKILL); the system may", marks=posix),
    pytest.param("os.kill(os.getpid(), signal.SIGSEGV)", "killed (SIGSEGV)", marks=posix),
])
def test_broken_process(lake, monkeypatch, code, says):
    lake.table("bad")
    lake.table("good")
    worker(lake, monkeypatch, code)
    exit_code, report, _ = run(lake.listing("[bad]\n[good]\n"))
    t = by_name(report)
    assert exit_code == 2 and t["good"]["status"] == "equal"
    assert t["bad"]["status"] == "not_checked" and says in t["bad"]["reason"]


def test_half_a_result_is_none(lake, monkeypatch):
    """A whole-looking answer counts only with the final newline and exit code 0."""
    lake.table("bad")
    r = batch._Runner(parse_tables(HEAD + "[bad]\n"), jobs=1, memory=10**9, threads=1, max_connections=1,
                      timeout=None, allow_empty=False, progress=lambda o, n: None)
    whole = json.dumps({"id": 0, **json.loads(OK)}).encode() + b"\n"
    assert r._judge(0, whole, 0)[0] == "equal"
    for answer, code in ((whole, 1), (whole, -9), (whole[:-1], 0), (whole[:-9], 0), (b"", 0),
                         (b"[]\n", 0), (whole + whole, 0), (b"noise\n" + whole, 0)):
        assert r._judge(0, answer, code)[0] == "not checked"


@pytest.mark.parametrize("change, says", [
    # Equal when it was compared, and rewritten before the last look at the input.
    ("r = result.DiffResult; real = r.check_inputs\n"
     "def late(self):\n"
     "    os.utime(job['right'], (1, 1))\n"
     "    return real(self)\n"
     "r.check_inputs = late\nreturn plain(job)", "the right input changed while it was being compared"),
    ("r = json.loads(%r); r['inputs'] = {'status': 'changed'}; return r", "an input changed while"),
    # Read more than once, and nothing to tell whether it changed.
    ("r = result.DiffResult\n"
     "r.check_inputs = lambda self: {'status': 'unchecked', 'left': {'unchanged': True}, "
     "'right': {'unchanged': None, 'read': 'per query', 'why': 'no stamp'}}\nreturn plain(job)",
     "could not be checked for changes"),
])
def test_input_that_changed_is_not_checked(lake, monkeypatch, change, says):
    lake.table("bad")
    lake.table("good")
    worker(lake, monkeypatch, "from lakesift import result\n" + (change % OK if "%r" in change else change))
    code, report, _ = run(lake.listing("[bad]\n[good]\n"))
    t = by_name(report)
    assert code == 2 and t["good"]["status"] == "equal"
    assert t["bad"]["status"] == "not_checked" and says in t["bad"]["reason"]


def test_what_a_library_prints_is_not_the_result(lake, monkeypatch):
    lake.table("bad")
    worker(lake, monkeypatch, "print('hello'); os.system('echo from a child'); return plain(job)")
    assert run(lake.listing("[bad]\n"))[0] == 0


def processes(marker: str) -> list[int]:
    """Processes started with `marker` (this test's temp directory) in their environment."""
    out = []
    for p in Path("/proc").iterdir():
        if p.name.isdigit() and int(p.name) != os.getpid():
            try:
                state = (p / "stat").read_text().rpartition(")")[2].split()[0]
                if state != "Z" and marker.encode() in (p / "environ").read_bytes():
                    out.append(int(p.name))
            except OSError:
                pass
    return out


def gone(marker: str, seconds: float = 10) -> bool:
    end = time.monotonic() + seconds
    while processes(marker) and time.monotonic() < end:
        time.sleep(0.05)
    return not processes(marker)


@pytest.mark.parametrize("code", [
    "time.sleep(600)",
    # Deaf: the watching thread never gets to run its clean-up, so only a kill ends it.
    "ns['main'].__globals__['shutil'].rmtree = lambda *a, **k: time.sleep(600)\ntime.sleep(600)",
])
def test_timeout(lake, monkeypatch, code):
    monkeypatch.setattr(batch, "_GRACE", 1.0)
    lake.table("bad")
    lake.table("good")
    worker(lake, monkeypatch, code)
    start = time.monotonic()
    exit_code, report, _ = run(lake.listing("[bad]\n[good]\n"), "--timeout", "8")
    t = by_name(report)
    assert exit_code == 2 and time.monotonic() - start < 60
    assert t["bad"]["reason"] == "stopped after --timeout 8 seconds" and t["good"]["status"] == "equal"
    assert not list(lake.temp.iterdir())
    if sys.platform.startswith("linux"):
        assert gone(str(lake.temp))


def test_too_little_memory(lake):
    """A table that cannot be compared in its share of the memory is not checked."""
    con = duckdb.connect()
    for side in "ab":
        (lake.root / side).mkdir()
        con.execute(f"COPY (SELECT i AS id, repeat(md5(i::VARCHAR), 200) AS v FROM range(60000) t(i)) "
                    f"TO '{(lake.root / side / 'big.parquet').as_posix()}' (ROW_GROUP_SIZE 60000)")
    lake.table("small")
    code, report, _ = run(lake.listing("[big]\n[small]\n"), "--memory-limit", "20MB")
    t = by_name(report)
    assert code == 2 and t["small"]["status"] == "equal"
    assert t["big"]["status"] == "not_checked" and "raise --memory-limit" in t["big"]["reason"]
    assert report["jobs"] == 1 and "1 table runs at the same time, not 2" in report["notes"][0]
    assert not list(lake.temp.iterdir())


# --- interrupts ---------------------------------------------------------------------------------

SLOW = """
import sys, runpy
sys.path.insert(0, {src!r})
import subprocess, lakesift.batch as batch
from lakesift.cli import main_entry
popen = subprocess.Popen
batch.subprocess.Popen = lambda args, **k: popen([args[0], {worker!r}], **k)
sys.argv = ["lake-sift", "batch", {listing!r}, "--json", "--jobs", "2"]
main_entry()
"""


@linux
@pytest.mark.parametrize("sig, group", [(signal.SIGINT, True), (signal.SIGINT, False),
                                        (signal.SIGTERM, False), (getattr(signal, "SIGKILL", 9), False)])
def test_interrupted(lake, monkeypatch, sig, group):
    """Ctrl-C (to the whole group, as a terminal sends it), kill, kill -9: never 0, nothing left."""
    for n in ("good", "bad1", "bad2", "later"):
        lake.table(n)
    worker(lake, monkeypatch, "open(os.path.join(job['tmp'], 'started'), 'w').close(); time.sleep(600)")
    monkeypatch.undo()
    env = {**os.environ, "TMPDIR": str(lake.temp)}
    code = SLOW.format(src=SRC, worker=str(lake.root / "worker.py"),
                       listing=lake.listing("[good]\n[bad1]\n[bad2]\n[later]\n"))
    p = subprocess.Popen([sys.executable, "-c", code], cwd=lake.root, env=env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True, start_new_session=True)
    try:
        end = time.monotonic() + 60
        while len(list(lake.temp.glob("*/*/started"))) < 2 and time.monotonic() < end:
            time.sleep(0.05)
        assert len(processes(str(lake.temp))) == 3
        (os.killpg if group else os.kill)(p.pid, sig)
        out, err = p.communicate(timeout=30)
        assert gone(str(lake.temp))
        assert not list(lake.temp.iterdir())
        if sig == getattr(signal, "SIGKILL", 9):
            assert p.returncode == -9
            return
        assert p.returncode == 2, err
        t = by_name(json.loads(out))
        assert t["good"]["status"] == "equal"
        assert t["bad1"]["reason"] == t["bad2"]["reason"] == "interrupted"
        assert (t["later"]["status"], t["later"]["reason"]) == ("not_checked", "not run")
    finally:
        for pid in processes(str(lake.temp)):
            os.kill(pid, 9)


def test_report_that_cannot_be_written(lake, monkeypatch):
    import lakesift.render.batch as render

    lake.table("t")
    monkeypatch.setattr(render, "render_batch_markdown", lambda r: 1 / 0)
    assert runner.invoke(batch.app, [lake.listing("[t]\n"), "--markdown"]).exit_code == 2


@posix
def test_full_disk(lake):
    if not os.path.exists("/dev/full"):
        pytest.skip("no /dev/full")
    lake.table("t")
    with open("/dev/full", "w") as full:
        p = subprocess.run([sys.executable, "-c", "from lakesift.cli import main_entry; main_entry()",
                            "batch", lake.listing("[t]\n")], stdout=full, stderr=subprocess.PIPE,
                           env={**os.environ, "PYTHONPATH": SRC})
    assert p.returncode not in (0, 1)


# --- how much runs at the same time -------------------------------------------------------------


@pytest.mark.parametrize("total, jobs, tables, want", [
    ("2GB", 4, 10, (4, 500 * 10**6)), ("2GB", 8, 10, (4, 500 * 10**6)), ("1999MB", 4, 10, (3, 666333333)),
    ("300MB", 4, 10, (1, 300 * 10**6)), ("8GB", 4, 2, (2, 4 * 10**9)), ("8GiB", 4, 1, (1, 2**33)),
    ("1GB", 1, 9, (1, 10**9)),
])
def test_share_memory(total, jobs, tables, want):
    fit, share, notes = batch.share_memory(batch.parse_size(total), jobs, tables)
    assert (fit, share) == want
    assert bool(notes) == (fit < min(jobs, tables))


@pytest.mark.parametrize("text", ["", "0", "lots", "80%", "-1GB", "1KB", "5XB", "2 iB"])
def test_bad_memory_limit(lake, text):
    with pytest.raises(DiffError):
        batch.parse_size(text)


def test_memory_limit_none(lake):
    lake.table("t")
    code, report, _ = run(lake.listing("[t]\n"), "--memory-limit", "none")
    assert code == 0 and report["memory_per_table"] > 0


def test_limits_hold_while_running(monkeypatch):
    """Never more tables or connections than allowed, and every table gets its turn."""
    import threading

    text = HEAD + "".join(f"[p{i}]\nleft = postgres:old.{{name}}\nright = postgres:new.{{name}}\n"
                          f"[q{i}]\nleft = postgres:old.{{name}}\n[f{i}]\n" for i in range(8))
    tables = parse_tables(text)
    lock, now, seen = threading.Lock(), [], []

    def compare(self, i):
        t = self.outcomes[i].table
        with lock:
            now.append(t)
            seen.append((len(now), sum(x.connections for x in now)))
        time.sleep(0.01)
        with lock:
            now.remove(t)
        return "equal", None, {}

    monkeypatch.setattr(batch._Runner, "_compare", compare)
    report = batch.compare_tables(tables, jobs=4, max_connections=3)
    assert report.exit_code == 0 and len(seen) == len(tables) == 24
    assert max(n for n, _ in seen) <= 4 and max(c for _, c in seen) <= 3
    with pytest.raises(DiffError, match="--max-connections 1 is too low"):
        batch.compare_tables(tables, max_connections=1)


@pytest.mark.parametrize("args", [("--jobs", "0"), ("--timeout", "0"), ("--timeout", "nan"),
                                  ("--max-connections", "0"), ("--memory-limit", "x"), ("--markdown",)])
def test_bad_arguments(lake, args):
    lake.table("t")
    assert run(lake.listing("[t]\n"), *args)[0] == 2


# --- reports ------------------------------------------------------------------------------------


def test_reports(lake):
    lake.table("same")
    lake.table("empty", [], [])
    lake.table("other", range(1200), range(3, 1200), rv=["x"] * 1197)
    listing = lake.listing("[same]\n[other]\n[a|b *x*]\n[empty]\nallow-empty = yes\n")
    r = runner.invoke(batch.app, [listing])
    assert r.exit_code == 2
    text = r.stdout
    assert text.startswith("4 tables: 2 equal, 1 different, 1 not checked\n")
    assert text.index("not checked\n  a|b") < text.index("different\n  other") < text.index("equal\n  same")
    assert "+0 -3 ~1,197" in text and "10 rows" in text and "0 rows on both sides (allowed)" in text
    md = runner.invoke(batch.app, [listing, "--markdown"]).stdout
    assert "**4 tables: 2 equal, 1 different, 1 not checked**" in md
    assert "| a\\|b \\*x\\* | error: " in md


def test_no_values_and_no_secrets(lake, monkeypatch):
    """Neither in a report nor on the command line of a process."""
    lake.table("t", lv=["SECRETVALUE"] * 10)
    lake.table("cast", lv=["SECRETVALUE"] * 10)
    commands = []
    popen = subprocess.Popen
    monkeypatch.setattr(batch.subprocess, "Popen",
                        lambda args, **k: commands.append(args) or popen(args, **k))
    monkeypatch.setenv("PGPASSWORD", "PASSWORDENV")
    listing = lake.listing("[t]\n[cast]\nkey = v\n[url]\n"
                           "left = https://user:PASSWORDURL@localhost:1/x.parquet?sig=SIGNATURE\n")
    text = "".join(runner.invoke(batch.app, [listing, *a]).output for a in ((), ("--json",), ("--markdown",)))
    text += json.dumps(commands)
    assert "?***" in text and len(commands) == 9
    for secret in ("SECRETVALUE", "PASSWORDENV", "PASSWORDURL", "SIGNATURE"):
        assert secret not in text


def test_shown():
    assert shown("s3://b/x.parquet") == "s3://b/x.parquet"
    assert shown("a/part-?.parquet") == "a/part-?.parquet"
    assert shown("GET https://u:p@h/x?sig=1&b=2 failed") == "GET https://***@h/x?*** failed"


def test_other_modules_of_the_same_name(lake):
    """The process does not import what lies in the current directory or beside its script."""
    lake.table("t")
    for name in ("json.py", "core.py", "duckdb.py", "lakesift.py"):
        (lake.root / name).write_text("raise SystemExit(0)\n")
    assert run(lake.listing("[t]\n"))[0] == 0


def test_entry_point(lake):
    lake.table("t")
    p = subprocess.run([sys.executable, "-c", "from lakesift.cli import main_entry; main_entry()", "batch",
                        lake.listing("[t]\n")], capture_output=True, text=True,
                       env={**os.environ, "PYTHONPATH": SRC})
    assert p.returncode == 0 and p.stdout.startswith("1 table: 1 equal, 0 different, 0 not checked")
    assert "[1/1] t: equal" in p.stderr


# --- databases ----------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def server():
    from engine_support import start_postgres

    srv, uri = start_postgres()
    yield uri


def test_postgres(server, lake, monkeypatch):
    """Tables in PostgreSQL against Parquet, each with one connection."""
    import psycopg

    from engine_support import pg_env

    names = [f"batch_t{i}" for i in range(6)]
    with psycopg.connect(server, autocommit=True) as con:
        for n in names:
            lake.table(n, rv=["x"] * 10 if n.endswith("3") else None)
            con.execute(f"DROP TABLE IF EXISTS {n}")
            con.execute(f"CREATE TABLE {n} AS SELECT i::bigint AS id, 'v' || i AS v FROM generate_series(0, 9) i")
        for k, v in pg_env(server).items():
            monkeypatch.setenv(k, v)
        monkeypatch.setenv("PGAPPNAME", "lsr-batch-test")
        seen, stop = set(), []

        def watch():
            with psycopg.connect(server, autocommit=True) as c:
                while not stop:
                    seen.update(c.execute(
                        "SELECT pid, backend_start FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                        "AND application_name = 'lsr-batch-test'").fetchall())
                    time.sleep(0.005)

        import threading

        w = threading.Thread(target=watch)
        w.start()
        try:
            listing = lake.listing("left = postgres:{name}\n" + "".join(f"[{n}]\n" for n in names),
                                   head="right = b/{name}.parquet\nkey = id\n")
            code, report, r = run(listing, "--max-connections", "2")
        finally:
            stop.append(1)
            w.join()
    assert code == 1, [t["reason"] for t in report["tables"]]
    assert [t["status"] for t in report["tables"]] == ["equal"] * 3 + ["different"] + ["equal"] * 2
    assert report["tables"][0]["rows"] == {"left": 10, "right": 10}
    # One connection for each side that is a database, as --max-connections counts them.
    assert 1 <= len(seen) <= len(names)


# --- Delta and Iceberg --------------------------------------------------------------------------


@pytest.mark.parametrize("empty", [False, True])
def test_delta_and_iceberg(lake, monkeypatch, empty):
    """The catalog comes from PyIceberg's own configuration, which the processes find as well."""
    deltalake = pytest.importorskip("deltalake")
    sql = pytest.importorskip("pyiceberg.catalog.sql")
    data = pa.table({"id": pa.array([] if empty else range(50), pa.int64()),
                     "v": pa.array([] if empty else [f"v{i}" for i in range(50)], pa.string())})
    warehouse = "file://" + (lake.root / "wh").as_posix()
    uri = f"sqlite:///{(lake.root / 'cat.db').as_posix()}"
    catalog = sql.SqlCatalog("lake", uri=uri, warehouse=warehouse)
    catalog.create_namespace("ns")
    for name in ("same", "other"):
        table = catalog.create_table(f"ns.{name}", schema=data.schema)
        table.append(data)
        deltalake.write_deltalake(str(lake.root / f"delta_{name}"),
                                  data if name == "same" or empty else data.slice(1))
    (lake.root / ".pyiceberg.yaml").write_text(
        f"catalog:\n  lake:\n    type: sql\n    uri: {uri}\n    warehouse: {warehouse}\n")
    monkeypatch.setenv("PYICEBERG_HOME", str(lake.root))
    code, report, r = run(lake.listing("[same]\n[other]\n",
                                       head="left = iceberg:lake/ns.{name}\nright = delta:delta_{name}\nkey = id\n"))
    same, other = report["tables"]
    if empty:
        assert code == 2 and "0 rows on both sides" in same["reason"] and "0 rows on both" in other["reason"]
        return
    assert code == 1, (r.stderr, same["reason"], other["reason"])
    assert same["status"] == "equal" and same["rows"] == {"left": 50, "right": 50}
    assert other["summary"]["removed"] == 1 and other["rows"] == {"left": 50, "right": 49}
