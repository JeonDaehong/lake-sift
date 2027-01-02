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

"""Compares one table for `lake-sift batch`, in a process of its own.

Run by path, never by hand: it reads one line of JSON (the job) from stdin and writes one JSON
object (the result) to stdout. The job comes over stdin because every user of the machine can read
a command line. stdin stays open while the comparison runs; when it closes, the parent is gone or
wants this process gone, and it ends at once.
"""

import os
import sys

# Python puts the directory of a script first on sys.path, where core.py or result.py would hide
# other modules of the same name. The package's own parent directory goes last instead.
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:] = [p for p in sys.path if os.path.abspath(p or os.curdir) != _HERE]
sys.path.append(os.path.dirname(_HERE))

import json  # noqa: E402
import shutil  # noqa: E402
import signal  # noqa: E402
import threading  # noqa: E402


def compare(job: dict) -> dict:
    """The result of one table; an exception when it could not be compared.

    With ``job["keep"]`` it also says what it rests on ("basis"). When that is what the earlier
    result ``job["earlier"]`` rested on, nothing is compared and the status is "same as earlier"."""
    import pyarrow

    from lakesift.cli import _input_notes, _source
    from lakesift.core import diff

    if job["threads"]:
        pyarrow.set_cpu_count(job["threads"])
        pyarrow.set_io_thread_count(job["threads"])
    left, right = _source(job["left"]), _source(job["right"])
    basis = why = None
    if job.get("keep"):
        basis, why = _basis(job, left, right)
        if basis is not None and basis == job.get("earlier"):
            return {"status": "same as earlier"}
    options = dict(job["options"])
    if options.get("changed_after"):
        options["changed_after"] = tuple(options["changed_after"])
    with diff(left, right, memory_limit=job["memory_limit"],
              threads=job["threads"], **options) as result:
        summary = result.summary()
        rows = result.row_counts()
        found = result.explanations
        out = {
            "status": "equal" if result.is_empty() else "different",
            "rows": {"left": rows[0], "right": rows[1]},
            "summary": summary,
            "schema_changes": [
                {"column": c.column, "kind": c.kind, "old_type": c.old_type, "new_type": c.new_type}
                for c in result.schema_changes],
            "changed_by_column": [{"column": c, "count": n} for c, n in result.changed_by_column],
            "explanations": None if found is None else found.to_obj(False),
            "left_out": result.left_out,
            "not_verified": result.not_verified,
            "groups": result.groups,
            "engine": result.engine,
        }
        # Last, after everything was read: did an input change meanwhile?
        out["inputs"] = result.check_inputs()
        out["notes"] = _input_notes(out["inputs"])
    if basis is not None and _basis(job, left, right)[0] != basis:
        basis, why = None, "an input was written during the comparison"
    return {**out, "basis": basis, "no_basis": why}


def _basis(job: dict, left, right) -> tuple:
    """(what the comparison rests on, None), or (None, why that is not known)."""
    from lakesift._batch_results import NoVersion, packages, source_version

    versions = {}
    for side, source in (("left", left), ("right", right)):
        try:
            versions[side] = {"source": job[side], **source_version(source)}
        except NoVersion as exc:
            return None, f"{side}: {exc}"
        except Exception as exc:  # the comparison itself says what is wrong
            return None, f"{side}: its version could not be read ({type(exc).__name__})"
    return json.loads(json.dumps({"packages": packages(), "options": job["options"], **versions})), None


def failure(exc: BaseException) -> dict:
    try:
        import duckdb

        from lakesift.redact import error_text

        text = error_text(exc)
        if isinstance(exc, duckdb.OutOfMemoryException) and "max_temp_directory_size" not in str(exc):
            text = f"not enough memory for this table; raise --memory-limit or lower --jobs. {text}"
    except Exception:  # lake-sift itself cannot be imported: no value has been read yet
        text = str(exc)
    return {"status": "error", "error": text or type(exc).__name__}


def _end_with_parent(pipe: int, tmp: str) -> None:
    """End this process when the parent closes the pipe, also by dying."""
    try:
        while os.read(pipe, 1024):
            pass
    except OSError:
        pass
    shutil.rmtree(tmp, ignore_errors=True)
    try:
        os.rmdir(os.path.dirname(tmp))  # the run's own directory, when this was its last table
    except OSError:
        pass
    os._exit(3)


def main() -> None:
    # Ctrl-C reaches every process of a terminal; the parent ends this one.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    # Only the result may go to the pipe, whatever a library prints. And nothing else may touch the
    # pipe the watching thread reads: on Windows a library that asks about stdin would wait for it.
    out, pipe = os.dup(1), os.dup(0)
    null = os.open(os.devnull, os.O_RDWR)
    os.dup2(null, 0)
    os.dup2(null, 1)

    line = b""
    while not line.endswith(b"\n"):
        piece = os.read(pipe, 65536)
        if not piece:
            os._exit(3)
        line += piece
    job = json.loads(line)
    threading.Thread(target=_end_with_parent, args=(pipe, job["tmp"]), daemon=True).start()
    try:
        result = compare(job)
    except BaseException as exc:
        result = failure(exc)
    try:
        from lakesift.result import json_dumps as dumps
    except Exception:
        dumps = json.dumps
    data = dumps({"id": job["id"], **result}).encode("utf-8", "backslashreplace") + b"\n"
    while data:
        data = data[os.write(out, data):]
    os.close(out)
    os._exit(0)  # the result is out; nothing a library does on its way out may change that


if __name__ == "__main__":
    main()
