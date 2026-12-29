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
"""Where a comparison spills to disk (`lakesift._spill`): a directory of its own, so that runs
at the same time do not disturb each other, and removed however the run ends."""

from __future__ import annotations

import gc
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time

import duckdb
import pytest
from typer.testing import CliRunner

import lakesift.core as core
from lakesift import ParquetSource, _spill, diff
from lakesift.cli import app

posix = pytest.mark.skipif(os.name != "posix", reason="POSIX signals and file modes")

# Sorts about 400 MB under a 100 MB limit and checks the rows that come back from disk.
WORK = """
def work(con):
    con.execute("SET GLOBAL threads = 2")
    con.execute("CREATE TABLE big AS SELECT i, repeat(md5(i::VARCHAR), 4) AS s FROM range(3000000) t(i)")
    n, bad = con.execute("SELECT count(*), count(*) FILTER (WHERE s <> repeat(md5(i::VARCHAR), 4)) "
                         "FROM (SELECT * FROM big ORDER BY s)").fetchall()[0]
    assert (n, bad) == (3000000, 0)
"""
# The command line tool, with that work added in the middle of the comparison.
CLI = WORK + """
import lakesift.core as core
real = core._has_duplicate_keys
def spill_first(con, view, key):
    if view == "l_all":
        work(con)
    return real(con, view, key)
core._has_duplicate_keys = spill_first
from lakesift.cli import main_entry
main_entry()
"""


@pytest.fixture
def temp(tmp_path, monkeypatch):
    """The temp directory a user chose, with a file and an old spill directory in it."""
    d = tmp_path / "chosen"
    (d / "lake-sift-spill").mkdir(parents=True)
    (d / "lake-sift-spill" / "theirs.tmp").write_text("x")
    (d / "notes.txt").write_text("x")
    for name in ("TMPDIR", "TEMP", "TMP"):
        monkeypatch.setenv(name, str(d))
    monkeypatch.setattr(tempfile, "tempdir", None)
    return d


def _spills(temp):
    return [d for d in temp.iterdir() if d.name.startswith(_spill.PREFIX)]


def _untouched(temp):
    return (sorted(p.name for p in temp.iterdir()) == ["lake-sift-spill", "notes.txt"]
            and (temp / "lake-sift-spill" / "theirs.tmp").exists())


@pytest.fixture
def small(tmp_path):
    con = duckdb.connect()
    for name, v in (("l", 1), ("r", 2)):
        con.execute(f"COPY (SELECT i AS id, {v} AS v FROM range(5000) t(i)) TO '{tmp_path / name}.parquet' (FORMAT parquet)")
    con.close()
    return str(tmp_path / "l.parquet"), str(tmp_path / "r.parquet")


def _start(tables, *args):
    return subprocess.Popen([sys.executable, "-c", CLI, *tables, "-k", "id", "--memory-limit", "100MB", *args], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def _wait_until_it_spills(temp, p):
    end = time.time() + 60
    while time.time() < end and p.poll() is None:
        if any(os.listdir(d) for d in _spills(temp)):
            return
        time.sleep(0.005)
    pytest.fail(f"nothing was spilled (exit {p.poll()})")


def test_runs_that_spill_at_the_same_time(small, temp):
    """With one directory for all, DuckDB 1.5 crashed (SIGSEGV)."""
    runs = [_start(small, "--summary", "--markdown") for _ in range(4)]
    _wait_until_it_spills(temp, runs[0])
    for p in runs:
        out, err = p.communicate(timeout=300)
        assert p.returncode == 1 and "| 5000 |" in out, (p.returncode, out, err[-500:])
    assert _untouched(temp)


def test_a_run_out_of_temp_space(small, temp):
    code = CLI.replace('    con.execute("CREATE', """    con.execute("SET GLOBAL max_temp_directory_size = '1MB'")
    con.execute("CREATE""", 1)
    p = subprocess.run([sys.executable, "-c", code, *small, "-k", "id", "--memory-limit", "100MB"],
                       capture_output=True, text=True)
    assert p.returncode == 2 and "max_temp_directory_size" in p.stderr, p.stderr
    assert _untouched(temp)


@posix
def test_ctrl_c(small, temp):
    p = _start(small)
    _wait_until_it_spills(temp, p)
    p.send_signal(signal.SIGINT)
    _, err = p.communicate(timeout=60)
    assert p.returncode == 2 and "interrupted" in err, (p.returncode, err[-500:])
    assert _untouched(temp)


@posix
def test_a_killed_run_leaves_its_directory_and_no_other_run_removes_it(small, temp):
    p = _start(small)
    _wait_until_it_spills(temp, p)
    p.kill()
    p.communicate()
    left, = _spills(temp)
    r = CliRunner().invoke(app, [*small, "-k", "id"])
    assert r.exit_code == 1 and _spills(temp) == [left] and os.listdir(left)


@pytest.mark.parametrize("limit", ["2GB", None])
@pytest.mark.parametrize("engine", ["sql", "bucket"])
def test_each_result_has_its_own_inside_the_chosen_one(small, temp, limit, engine):
    """Also without a memory limit, where DuckDB's default is `.tmp` in the working directory."""
    left, right = map(ParquetSource, small)
    with diff(left, right, ["id"], memory_limit=limit, engine=engine) as a:
        with diff(left, right, ["id"], memory_limit=limit, engine=engine) as b:
            used = {r._resource.execute("SELECT current_setting('temp_directory')").fetchall()[0][0] for r in (a, b)}
            assert used == {str(d) for d in _spills(temp)} and len(used) == 2
            if os.name == "posix":
                assert {stat.S_IMODE(os.stat(d).st_mode) for d in used} == {0o700}
        assert len(_spills(temp)) == 1 and len(list(a.changed_cells)) == 5000
    assert _untouched(temp)


def test_errors_before_there_is_a_result(small, temp):
    for args in (["-k", "nope"], ["-k", "id", "--memory-limit", "lots"], ["-k", "id", "-c", "nope"]):
        assert CliRunner().invoke(app, [*small, *args]).exit_code == 2
        assert _untouched(temp), args
    for args in (["--schema-only"], ["--preview", "-k", "id"]):
        CliRunner().invoke(app, [*small, *args])
        assert _untouched(temp), args


def test_a_result_that_is_never_closed(small, temp):
    r = diff(*map(ParquetSource, small), ["id"])
    assert next(iter(r.changed_cells)) and _spills(temp)
    del r
    gc.collect()
    assert _untouched(temp)


@posix
@pytest.mark.parametrize("end", ["", "raise SystemExit(3)", "raise RuntimeError"])
def test_a_program_that_ends_with_a_spilled_connection_open(temp, end):
    code = ("import lakesift.core as c, os\nk = c.connect('60MB')\n"
            "k.execute(\"CREATE TABLE t AS SELECT i, repeat(md5(i::VARCHAR), 3) s FROM range(1500000) t(i)\")\n"
            "d = k.execute(\"SELECT current_setting('temp_directory')\").fetchall()[0][0]\n"
            f"assert os.listdir(d)\n{end}\n")
    p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert p.returncode == {"": 0, "raise SystemExit(3)": 3}.get(end, 1), p.stderr
    assert "AssertionError" not in p.stderr and _untouched(temp)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_a_forked_child_leaves_the_parents_directory(temp):
    con = core.connect()
    pid = os.fork()
    if pid == 0:
        _spill._dirs[con]()  # what the child's exit or collection would run
        os._exit(0)
    os.waitpid(pid, 0)
    assert len(_spills(temp)) == 1
    _spill.close(con)
    assert _untouched(temp)


def test_a_directory_changed_afterwards_is_not_removed(tmp_path, temp):
    mine = tmp_path / "mine"
    mine.mkdir()
    con = core.connect()
    con.execute("SET GLOBAL temp_directory = ?", [str(mine)])
    _spill.close(con)
    assert mine.is_dir() and _untouched(temp)


def test_no_directory_can_be_made(small, temp, monkeypatch):
    def full(**_):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(tempfile, "mkdtemp", full)
    r = CliRunner().invoke(app, [*small, "-k", "id"])
    assert r.exit_code == 2 and "temporary files" in " ".join(r.output.split())


def test_the_bucket_engines_own_store(temp):
    from lakesift.engine import bucket

    con = bucket._store()
    assert len(_spills(temp)) == 1
    _spill.close(con)
    assert _untouched(temp)
