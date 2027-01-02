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

"""`lake-sift batch TABLES.ini`: compare many pairs of tables and report on one page.

Every table of the list (`lakesift._batch_file`) starts as "not checked: not run". Only a whole
result from the process that compared it makes it "equal" or "different"; whatever else happens
leaves it "not checked", with the reason. One such table makes the exit code 2.

Each table is compared in a process of its own (`lakesift._batch_worker`), so one that runs out of
memory or crashes takes only itself down. `--memory-limit` is for all of them together and is split
between the tables that run at the same time, as are the threads.
"""

from __future__ import annotations

import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

import typer
from rich.console import Console
from rich.markup import escape

from lakesift import __version__
from lakesift._batch_file import Table, read_tables, shown
from lakesift._batch_results import Results
from lakesift.core import DEFAULT_MEMORY_LIMIT, DiffError

EQUAL, DIFFERENT, NOT_CHECKED = "equal", "different", "not checked"
EXIT = {EQUAL: 0, DIFFERENT: 1, NOT_CHECKED: 2}

# Below this a table of long text can fail where it would finish with more, so fewer tables run at
# the same time instead.
MIN_SHARE = 500 * 1000**2
_GRACE = 5.0  # seconds a process has to end by itself before it is killed


@dataclass
class Outcome:
    table: Table
    status: str = NOT_CHECKED
    reason: str | None = "not run"
    result: dict[str, Any] = field(default_factory=dict)
    seconds: float | None = None
    earlier: str | None = None  # when it was compared, for a result taken from an earlier run

    def to_obj(self) -> dict[str, Any]:
        r = self.result
        return {
            "name": self.table.name, "status": self.status.replace(" ", "_"), "reason": self.reason,
            "left": shown(self.table.left), "right": shown(self.table.right),
            "key": self.table.options["key"], "seconds": self.seconds,
            "earlier_result_of": self.earlier,
            **{k: r.get(k) for k in ("rows", "summary", "schema_changes", "changed_by_column",
                                     "explanations", "left_out", "not_verified", "groups", "engine", "inputs", "notes")},
        }


@dataclass
class Report:
    outcomes: list[Outcome]
    notes: list[str]
    jobs: int
    memory_per_table: int | None

    def named(self, status: str) -> list[Outcome]:
        return [o for o in self.outcomes if o.status == status]

    @property
    def exit_code(self) -> int:
        return max((EXIT[o.status] for o in self.outcomes), default=2)

    def headline(self) -> str:
        n = Counter(o.status for o in self.outcomes)
        total = len(self.outcomes)
        return (f"{total:,} {'table' if total == 1 else 'tables'}: "
                + ", ".join(f"{n[s]:,} {s}" for s in (EQUAL, DIFFERENT, NOT_CHECKED)))

    def to_obj(self) -> dict[str, Any]:
        n = Counter(o.status for o in self.outcomes)
        return {
            "lake_sift": __version__, "exit_code": self.exit_code, "values": "masked",
            "summary": {"tables": len(self.outcomes), "equal": n[EQUAL],
                        "different": n[DIFFERENT], "not_checked": n[NOT_CHECKED]},
            "jobs": self.jobs, "memory_per_table": self.memory_per_table, "notes": self.notes,
            "tables": [o.to_obj() for o in self.outcomes],
        }


# --- how much runs at the same time -----------------------------------------------------------

_SIZE = re.compile(r"\s*(\d+(?:\.\d+)?)\s*([KMGT]?)(I?)B?\s*", re.IGNORECASE)


def parse_size(text: str) -> int:
    """Bytes of a size as DuckDB writes it: 1GB is 1000**3, 1GiB is 1024**3."""
    m = _SIZE.fullmatch(text)
    size = 0
    if m and not (m[3] and not m[2]):
        size = int(float(m[1]) * (1024 if m[3] else 1000) ** " KMGT".index(m[2].upper() or " "))
    if size < 1000**2:
        raise DiffError(f"invalid memory limit {text!r}: write a size of at least 1MB, such as 8GB")
    return size


def _duckdb_default(setting: str) -> str:
    import duckdb

    con = duckdb.connect()
    try:
        return str(con.execute(f"SELECT current_setting('{setting}')").fetchall()[0][0])
    finally:
        con.close()


def _size_text(n: int) -> str:
    return f"{n / 1000**3:.3g} GB" if n >= 1000**3 else f"{n / 1000**2:.3g} MB"


def share_memory(total: int, jobs: int, tables: int) -> tuple[int, int, list[str]]:
    """(tables at the same time, bytes for each, what to tell the user)."""
    wanted = min(jobs, tables)
    fit = max(1, min(wanted, total // MIN_SHARE))
    notes = []
    if fit < wanted:
        notes.append(f"{fit} {'table runs' if fit == 1 else 'tables run'} at the same time, not "
                     f"{wanted}: --memory-limit {_size_text(total)} is for all of them together, and "
                     f"each needs {_size_text(MIN_SHARE)}")
    return fit, total // fit, notes


# --- running ----------------------------------------------------------------------------------


class _Runner:
    def __init__(self, tables: Sequence[Table], *, jobs: int, memory: int, threads: int,
                 max_connections: int, timeout: float | None, allow_empty: bool,
                 progress: Callable[[Outcome, int], None], results: Results | None = None,
                 resume: bool = False) -> None:
        self.outcomes = [Outcome(t) for t in tables]
        self.jobs, self.memory, self.threads = jobs, memory, threads
        self.max_connections, self.timeout = max_connections, timeout
        self.allow_empty, self.progress = allow_empty, progress
        self.results, self.resume = results, resume
        self.lock = threading.Lock()
        self.stopping: str | None = None
        self.running: dict[int, subprocess.Popen] = {}
        self.stopped: dict[int, str] = {}  # why a process was made to end
        self.done: "queue.Queue[int]" = queue.Queue()

    def run(self) -> bool:
        """Compare every table; False when it was interrupted. No process is left either way."""
        try:
            self.tmp = tempfile.mkdtemp(prefix="lake-sift-batch-")
        except OSError as exc:
            raise DiffError(f"cannot make a directory for temporary files: {exc}") from None
        waiting = list(range(len(self.outcomes)))
        busy: dict[int, threading.Thread] = {}
        finished = 0
        try:
            while waiting or busy:
                i = self._next(waiting, busy)
                while i is not None:
                    waiting.remove(i)
                    busy[i] = threading.Thread(target=self._table, args=(i,), daemon=True)
                    busy[i].start()
                    i = self._next(waiting, busy)
                try:
                    i = self.done.get(timeout=0.2)  # a wait without an end ignores Ctrl-C on Windows
                except queue.Empty:
                    continue
                busy.pop(i).join()
                finished += 1
                self.progress(self.outcomes[i], finished)
            return True
        except KeyboardInterrupt:
            return False
        finally:
            before = _interrupts(signal.SIG_IGN)  # nothing may cut the clean-up short
            self._stop_all("interrupted")
            for thread in busy.values():
                if thread.ident is not None:
                    thread.join(_GRACE)
            shutil.rmtree(self.tmp, ignore_errors=True)
            _interrupts(before)

    def _next(self, waiting: list[int], busy: dict) -> int | None:
        """The first waiting table there is a place and enough database connections for."""
        if len(busy) >= self.jobs:
            return None
        free = self.max_connections - sum(self.outcomes[i].table.connections for i in busy)
        return next((i for i in waiting if self.outcomes[i].table.connections <= free), None)

    def _table(self, i: int) -> None:
        o, start = self.outcomes[i], time.monotonic()
        try:
            status, reason, result = self._compare(i)
        except Exception as exc:
            status, reason, result = NOT_CHECKED, f"could not run the comparison: {exc}", {}
        o.result, o.seconds = result, round(time.monotonic() - start, 3)
        kept = (status, reason)
        if self.results is not None and not o.earlier and not self.stopping:
            try:
                self._keep(o, status, reason)
            except Exception as exc:
                kept = NOT_CHECKED, f"error: its result could not be written: {_line(str(exc))}"
        o.status, o.reason = kept
        self.done.put(i)

    def _keep(self, o: Outcome, status: str, reason: str | None) -> None:
        basis, why = o.result.get("basis"), o.result.get("no_basis")
        if status == NOT_CHECKED:
            basis, why = None, "it was not checked"
        elif basis is None and why is None:
            why = "its source holds a secret, which is not written"
        report = Outcome(o.table, status, reason, o.result, o.seconds).to_obj()
        result = {k: v for k, v in o.result.items() if k not in ("basis", "no_basis", "id")}
        self.results.save(o.table.name, report, result, basis, why)

    def _compare(self, i: int) -> tuple[str, str | None, dict]:
        table = self.outcomes[i].table
        tmp = os.path.join(self.tmp, str(i))
        os.mkdir(tmp)
        # What a source is goes into the results, so one with a secret in it cannot be kept there.
        keep = self.results is not None and all(s == shown(s) for s in (table.left, table.right))
        earlier = self.results.load(table.name) if keep and self.resume else None
        if earlier and self._verdict(table, earlier["result"])[0] == NOT_CHECKED:
            earlier = None
        job = json.dumps({"id": i, "left": table.left, "right": table.right,
                          "keep": keep, "earlier": earlier and earlier["basis"],
                          "options": table.options, "threads": self.threads, "tmp": tmp,
                          "memory_limit": f"{self.memory // 1000}KB"})
        with self.lock:
            if self.stopping:
                return NOT_CHECKED, "not run", {}
            # stderr is dropped: a library may print values there.
            proc = subprocess.Popen(
                [sys.executable, str(Path(__file__).with_name("_batch_worker.py"))],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                env={**os.environ, "TMPDIR": tmp, "TEMP": tmp, "TMP": tmp}, bufsize=0)
            self.running[i] = proc
        timer = None
        try:
            if self.timeout is not None:
                timer = threading.Timer(self.timeout, self._stop, (
                    [i], f"stopped after --timeout {self.timeout:g} seconds"))
                timer.daemon = True
                timer.start()
            try:
                data = memoryview(job.encode() + b"\n")
                while data:
                    data = data[proc.stdin.write(data):]
            except (OSError, ValueError):
                pass  # it ended already; what it says (nothing) decides
            answer = proc.stdout.read()
            code = proc.wait()
        finally:
            if timer is not None:
                timer.cancel()
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            with self.lock:
                self.running.pop(i, None)
            for pipe in (proc.stdin, proc.stdout):
                try:
                    pipe.close()
                except OSError:
                    pass
            shutil.rmtree(tmp, ignore_errors=True)
        return self._judge(i, answer, code, earlier)

    def _judge(self, i: int, answer: bytes, code: int,
               earlier: dict | None = None) -> tuple[str, str | None, dict]:
        """What a table's process found. Anything but a whole and sound result is "not checked"."""
        try:
            result = json.loads(answer) if code == 0 and answer.endswith(b"\n") else None
        except ValueError:
            result = None
        if not isinstance(result, dict) or result.get("id") != i:
            if i in self.stopped:
                return NOT_CHECKED, self.stopped[i], {}
            return NOT_CHECKED, _ended(code), {}
        if result.get("status") == "error":
            return NOT_CHECKED, "error: " + _line(shown(str(result.get("error")))), {}
        if earlier and result.get("status") == "same as earlier":
            self.outcomes[i].earlier = earlier["compared_at"]
            result = earlier["result"]
        return self._verdict(self.outcomes[i].table, result)

    def _verdict(self, table: Table, result: Any) -> tuple[str, str | None, dict]:
        """What a result says about a table, new or from an earlier run."""
        try:
            left, right = result["rows"]["left"], result["rows"]["right"]
            found = {k: result["summary"][k] for k in (
                "added", "removed", "changed", "changed_cells", "schema_changes")}
            sound = all(type(n) is int and n >= 0 for n in (left, right, *found.values()))
        except (KeyError, TypeError):
            sound = False
        # The process refuses these itself; a changed input must not pass even if it did not.
        if (result.get("inputs") or {}).get("status") == "changed":
            return NOT_CHECKED, "error: an input changed while it was being compared", {}
        if sound and result.get("status") == DIFFERENT and any(found.values()):
            return DIFFERENT, None, result
        if not (sound and result.get("status") == EQUAL and not any(found.values()) and left == right):
            return NOT_CHECKED, "error: the result does not add up", {}
        if left == 0:
            if not (self.allow_empty if table.allow_empty is None else table.allow_empty):
                return NOT_CHECKED, "0 rows on both sides; allow-empty = yes if that is right", result
        return EQUAL, None, result

    def _stop(self, which: Sequence[int], why: str) -> None:
        """End processes: ask by closing their stdin, then kill."""
        with self.lock:
            procs = {i: self.running[i] for i in which if i in self.running}
            for i in procs:
                self.stopped.setdefault(i, why)
        for proc in procs.values():
            try:
                proc.stdin.close()
            except OSError:
                pass
        end = time.monotonic() + _GRACE
        for proc in procs.values():
            try:
                proc.wait(max(0.0, end - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()

    def _stop_all(self, why: str) -> None:
        with self.lock:
            self.stopping = why
            which = list(self.running)
        if which:
            self._stop(which, why)


def _ended(code: int) -> str:
    if code < 0:
        try:
            name = signal.Signals(-code).name
        except ValueError:
            name = f"signal {-code}"
        more = "; the system may have run out of memory" if name == "SIGKILL" else ""
        return f"error: the comparison was killed ({name}){more}"
    return f"error: the comparison ended without a result (exit code {code})"


def _line(text: str) -> str:
    """One printable line."""
    return "".join(c if c.isprintable() else "?" for c in " ".join(text.split()))


def _interrupts(handler: Any) -> Any:
    """Set what Ctrl-C does and return what it did; only the main thread may."""
    if threading.current_thread() is threading.main_thread():
        return signal.signal(signal.SIGINT, handler)
    return None


def _stated_note(outcomes: Sequence[Outcome]) -> str | None:
    n = sum(bool(o.result.get("not_verified")) for o in outcomes)
    return (f"{n:,} of {len(outcomes):,} results rest on something the user stated and lake-sift could "
            "not verify; see 'not verified' at the table") if n else None


def compare_tables(tables: Sequence[Table], *, jobs: int = 4,
                   memory_limit: str = DEFAULT_MEMORY_LIMIT, max_connections: int = 8,
                   timeout: float | None = None, allow_empty: bool = False,
                   results: str | None = None, resume: bool = False,
                   progress: Callable[[Outcome, int], None] = lambda outcome, finished: None,
                   tell: Callable[[str], None] = lambda note: None) -> Report:
    if resume and results is None:
        raise DiffError("--resume needs --results, the directory of the earlier run")
    try:
        store = None if results is None else Results(results)
    except OSError as e:
        raise DiffError(f"cannot write to {results!r}: {e.strerror or e}") from None
    most = max(t.connections for t in tables)
    if most > max_connections:
        raise DiffError(f"--max-connections {max_connections} is too low: a table whose two sides are "
                        f"databases needs {most}")
    none = memory_limit.strip().lower() == "none"
    total = parse_size(_duckdb_default("memory_limit") if none else memory_limit)
    jobs, share, notes = share_memory(total, jobs, len(tables))
    for note in notes:
        tell(note)
    runner = _Runner(tables, jobs=jobs, memory=share,
                     threads=max(1, int(_duckdb_default("threads")) // jobs),
                     max_connections=max_connections, timeout=timeout, allow_empty=allow_empty,
                     progress=progress, results=store, resume=resume)
    if not runner.run():
        notes.append("interrupted; the tables that had not finished were not checked")
        tell(notes[-1])
    earlier = sum(o.earlier is not None for o in runner.outcomes)
    if earlier:
        notes.append(f"{earlier:,} of {len(tables):,} results are from an earlier run; nothing they rest "
                     "on has changed")
    stated = _stated_note(runner.outcomes)
    if stated:
        notes.append(stated)
    report = Report(runner.outcomes, notes, jobs, share)
    if store is not None:
        from lakesift.render.batch import render_batch_markdown
        from lakesift.result import json_dumps

        try:
            store.write(store.dir / "summary.json", json_dumps(report.to_obj(), indent=2) + "\n")
            store.write(store.dir / "summary.md", render_batch_markdown(report))
        except OSError as e:
            raise DiffError(f"cannot write to {results!r}: {e.strerror or e}") from None
    return report


# --- the command ------------------------------------------------------------------------------

app = typer.Typer(add_completion=False)


@app.command()
def batch(
    tables: str = typer.Argument(..., help="The list of tables: an INI file with one section per "
                                 "table and a section named defaults"),
    jobs: int = typer.Option(4, "--jobs", "-j", min=1, help="Tables compared at the same time"),
    memory_limit: str = typer.Option(
        DEFAULT_MEMORY_LIMIT, "--memory-limit",
        help="Memory of the engine for all tables together (e.g. 8GB), split between those that run "
        "at the same time; with less than 500 MB for each, fewer run. 'none' = DuckDB's default "
        "(80% of RAM), also for all together"),
    max_connections: int = typer.Option(
        8, "--max-connections", min=1,
        help="Database connections open at the same time; a table takes one per side that is a database"),
    timeout: Optional[float] = typer.Option(
        None, "--timeout", help="Seconds one table may take; then it is stopped and not checked"),
    allow_empty: bool = typer.Option(
        False, "--allow-empty",
        help="Count a table with 0 rows on both sides as equal, unless its section says "
        "allow-empty = no. By default it is not checked"),
    results: Optional[str] = typer.Option(
        None, "--results", metavar="DIR",
        help="Keep the result of every table and the summary as files in this directory"),
    resume: bool = typer.Option(
        False, "--resume",
        help="With --results: do not compare a table again when its earlier result is equal or "
        "different and its inputs, options and the versions of lake-sift and its libraries are the "
        "same. PostgreSQL, Redshift and Databricks tables are always compared again"),
    json_out: bool = typer.Option(False, "--json", help="Machine-readable JSON output"),
    markdown: bool = typer.Option(False, "--markdown", help="Markdown report"),
) -> None:
    """Compare every pair of tables in a list and report on one page.

    Exit code: 2 when any table could not be checked, else 1 when any differs, else 0.
    """
    from lakesift.render.batch import render_batch_human, render_batch_markdown

    err = Console(stderr=True, soft_wrap=True, highlight=False)
    try:
        if json_out and markdown:
            raise DiffError("--json and --markdown cannot be combined.")
        if timeout is not None and not 0 < timeout <= 10**6:
            raise DiffError("--timeout must be above 0 and at most 1000000 seconds.")
        listed = read_tables(tables)

        def progress(o: Outcome, finished: int) -> None:
            how = f"earlier result of {o.earlier}" if o.earlier else f"{o.seconds:.1f} s"
            err.print(escape(f"[{finished}/{len(listed)}] {_line(o.table.name)}: {o.status} ({how})"))

        report = compare_tables(
            listed, jobs=jobs, memory_limit=memory_limit, max_connections=max_connections,
            timeout=timeout, allow_empty=allow_empty, results=results, resume=resume,
            progress=progress, tell=lambda note: err.print(escape(f"note: {note}")))
        if json_out:
            from lakesift.result import json_dumps

            sys.stdout.write(json_dumps(report.to_obj(), indent=2) + "\n")
        elif markdown:
            sys.stdout.write(render_batch_markdown(report))
        else:
            render_batch_human(report, Console(soft_wrap=True, highlight=False))
        sys.stdout.flush()
        code = report.exit_code
    except KeyboardInterrupt:
        err.print("[red]error:[/red] interrupted; the comparison did not finish.")
        code = 2
    except Exception as e:
        from lakesift.redact import error_text

        err.print(f"[red]error:[/red] {escape(shown(error_text(e)))}")
        code = 2
    raise typer.Exit(code=code)


def _terminated(signum: int, frame: Any) -> None:
    raise KeyboardInterrupt


def run(argv: Sequence[str]) -> None:
    """`lake-sift batch ...`; ends the process with the exit code."""
    # What ends a job in CI: clean up and report as after Ctrl-C.
    signal.signal(signal.SIGTERM, _terminated)
    try:
        app(args=list(argv), prog_name="lake-sift batch")
    except KeyboardInterrupt:
        sys.exit(2)
