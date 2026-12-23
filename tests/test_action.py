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

"""The GitHub Action's own bash steps, run for real against this checkout's CLI.

The action is a gate: whatever its inputs, it may only pass when a comparison actually ran
and found the sides identical (or found differences with fail-on-diff off). These tests
lift the `run:` scripts out of action.yml and execute them the way a runner does
(`bash -eo pipefail`), with a `lake-sift` shim on PATH that runs this checkout.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ACTION = Path(__file__).parent.parent / "action.yml"
BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


def _step(name: str) -> str:
    """The `run: |` script of the composite step called `name`, dedented."""
    lines = ACTION.read_text(encoding="utf-8").splitlines()
    start = next(i for i, ln in enumerate(lines) if ln.strip() == f"- name: {name}")
    run = next(i for i in range(start, len(lines)) if lines[i].strip() == "run: |")
    body: list[str] = []
    indent = None
    for ln in lines[run + 1:]:
        if ln.strip() == "":
            body.append("")
            continue
        cur = len(ln) - len(ln.lstrip())
        if indent is None:
            indent = cur
        if cur < indent:
            break
        body.append(ln[indent:])
    return "\n".join(body) + "\n"


def _posix(p: Path | str) -> str:
    return str(p).replace("\\", "/")


@pytest.fixture()
def runner(tmp_path):
    """Run the action's 'Run lake-sift' then 'Enforce diff gate' steps.

    Returns a function(inputs) -> (gate_exit_code, outputs, report_text). The gate exit
    code is the run step's own exit code if that step already failed (a composite action
    stops at the first failing step).
    """
    bindir = tmp_path / "bin"
    bindir.mkdir()
    shim = bindir / "lake-sift"
    shim.write_text(f'#!/usr/bin/env bash\nexec "{_posix(sys.executable)}" -m lakesift.cli "$@"\n')
    shim.chmod(0o755)

    pq.write_table(pa.table({"id": [1, 2], "v": ["a", "b"]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [1, 2], "v": ["a", "B"]}), tmp_path / "b.parquet")

    defaults = {
        "left": "a.parquet", "right": "a.parquet", "key": "id", "columns": "", "exclude": "",
        "tolerance": "", "sample": "", "ignore-case": "false", "allow-duplicates": "false",
        "fail-on-diff": "true",
    }

    def run(**inputs):
        vals = {**defaults, **{k.replace("_", "-"): v for k, v in inputs.items()}}
        out = tmp_path / "gh_output"
        summary = tmp_path / "gh_summary"
        out.write_text("")
        summary.write_text("")
        env = {
            **os.environ,
            "PATH": _posix(bindir) + os.pathsep + os.environ.get("PATH", ""),
            "RUNNER_TEMP": _posix(tmp_path),
            "GITHUB_OUTPUT": _posix(out),
            "GITHUB_STEP_SUMMARY": _posix(summary),
            "PYTHONIOENCODING": "utf-8",
        }
        env.update({f"LS_{k.upper().replace('-', '_')}": v for k, v in vals.items()})
        step = subprocess.run(
            [BASH, "--noprofile", "--norc", "-eo", "pipefail", "-c", _step("Run lake-sift")],
            cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8", timeout=120,
        )
        outputs = dict(
            ln.split("=", 1) for ln in out.read_text(encoding="utf-8").splitlines() if "=" in ln
        )
        report = Path(outputs["report"]).read_text(encoding="utf-8") if "report" in outputs else ""
        log = step.stdout + step.stderr  # everything the job log would show
        if step.returncode != 0:
            return step.returncode, outputs, report + log
        env["LS_CODE"] = outputs.get("exit_code", "")
        gate = subprocess.run(
            [BASH, "--noprofile", "--norc", "-eo", "pipefail", "-c", _step("Enforce diff gate")],
            cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8", timeout=60,
        )
        return gate.returncode, outputs, report + log + gate.stdout + gate.stderr

    return run


def test_identical_passes(runner):
    code, out, report = runner()
    assert code == 0 and out["exit_code"] == "0" and out["diff"] == "false"
    assert "No differences" in report


def test_differences_fail_the_gate(runner):
    code, out, _ = runner(right="b.parquet")
    assert code == 1 and out["exit_code"] == "1" and out["diff"] == "true"


def test_differences_pass_when_fail_on_diff_is_off(runner):
    code, out, _ = runner(right="b.parquet", fail_on_diff="false")
    assert code == 0 and out["diff"] == "true"


# Regression: `left: --version` made the CLI print its version and exit 0, and the gate
# passed without comparing anything. No input may be read as an option or a subcommand.
@pytest.mark.parametrize("field", ["left", "right"])
@pytest.mark.parametrize("value", [
    "--version", "--help", "-h", "web", "audit", "--schema-only", "--preview", "-", "--",
    "--version\n", " --version", "--key=id",
])
def test_operand_inputs_are_never_options(runner, field, value):
    code, out, _ = runner(**{field: value})
    assert code != 0, (field, value, out)
    assert out.get("diff") != "false"


@pytest.mark.parametrize("left,right", [("web", "--help"), ("audit", "--help"), ("--help", "web")])
def test_operand_pairs_cannot_form_a_subcommand(runner, left, right):
    code, out, _ = runner(left=left, right=right)
    assert code != 0, (left, right, out)


@pytest.mark.parametrize("field,value", [
    ("key", "--version"), ("key", "--help"), ("key", "-h"),
    ("columns", "--version"), ("exclude", "--help"), ("tolerance", "--version"),
    ("sample", "--version"), ("columns", "--schema-only"), ("key", "id\n--version"),
])
def test_option_inputs_are_never_options(runner, field, value):
    code, out, _ = runner(right="b.parquet", **{field: value})
    assert code != 0, (field, value, out)
    assert out.get("diff") != "false"


@pytest.mark.parametrize("field", ["left", "right", "key"])
@pytest.mark.parametrize("value", ["", "   ", "\n", " , "])
def test_blank_required_inputs_fail(runner, field, value):
    code, out, _ = runner(**{field: value})
    assert code != 0, (field, repr(value))
    assert out.get("diff") != "false"


@pytest.mark.parametrize("field", ["fail-on-diff", "ignore-case", "allow-duplicates"])
@pytest.mark.parametrize("value", ["True", "yes", "1", "", " true"])
def test_booleans_must_be_true_or_false(runner, field, value):
    """A mistyped boolean must not quietly mean false (fail-on-diff: True disabled the gate)."""
    # Identical sides for the comparison flags, so a value quietly read as "false" passes.
    right = "b.parquet" if field == "fail-on-diff" else "a.parquet"
    code, _, _ = runner(right=right, **{field: value})
    assert code != 0, (field, value)


def test_multi_value_inputs_still_work(runner):
    code, out, _ = runner(right="b.parquet", columns="v", key=" id ", fail_on_diff="false")
    assert code == 0 and out["exit_code"] == "1"
    code, out, _ = runner(right="b.parquet", exclude="v")
    assert code == 0 and out["exit_code"] == "0"


def test_operands_with_spaces_and_dashes_inside_are_paths(runner, tmp_path):
    shutil.copy(tmp_path / "a.parquet", tmp_path / "my data-a.parquet")
    code, out, _ = runner(left="my data-a.parquet")
    assert code == 0 and out["exit_code"] == "0"


def test_exit_zero_without_a_report_is_not_a_pass(runner, tmp_path):
    """Belt and braces: even if the CLI exits 0, the gate passes only when the report
    says a comparison finished identical."""
    shim = tmp_path / "bin" / "lake-sift"
    shim.write_text("#!/usr/bin/env bash\necho 'lake-sift 9.9.9'\nexit 0\n")
    code, out, _ = runner()
    assert code != 0
    assert out.get("diff") != "false"


def test_exit_one_without_a_report_is_an_error(runner, tmp_path):
    shim = tmp_path / "bin" / "lake-sift"
    shim.write_text("#!/usr/bin/env bash\necho 'Usage: ...' >&2\nexit 1\n")
    code, out, _ = runner(fail_on_diff="false")
    assert code != 0


def test_report_markers_match_the_renderer(tmp_path):
    """The action recognizes a finished comparison by markers the Markdown renderer prints;
    keep them in sync."""
    from lakesift import ParquetSource, diff
    from lakesift.render.markdown import render_markdown

    text = ACTION.read_text(encoding="utf-8")
    head = re.search(r"LS_REPORT_HEAD='([^']*)'", text).group(1)
    same = re.search(r"LS_REPORT_SAME='([^']*)'", text).group(1)
    pq.write_table(pa.table({"id": [1], "v": ["a"]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [1], "v": ["b"]}), tmp_path / "b.parquet")
    a, b = ParquetSource(str(tmp_path / "a.parquet")), ParquetSource(str(tmp_path / "b.parquet"))
    with diff(a, a, key=["id"]) as r:
        md = render_markdown(r)
    assert md.splitlines()[0] == head and same in md
    with diff(a, b, key=["id"]) as r:
        md = render_markdown(r)
    assert md.splitlines()[0] == head and same not in md


@pytest.mark.parametrize("extras,version,ok", [
    ("", "", True),
    ("iceberg,delta", "0.7.0", True),
    ("web", "0.7.0rc1", True),
    ("iceberg] @ https://example.invalid/x.whl #", "", False),
    ("", "0.6.0; python_version<'3'", False),
    ("", "0.6.0 --index-url https://example.invalid", False),
    ("", ">=0", False),
    ("delta\nweb", "", False),
])
def test_install_inputs_are_validated(tmp_path, extras, version, ok):
    """extras/version end up inside a pip requirement; only plain values may get there."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "pip.log"
    shim = bindir / "python3"
    shim.write_text(f'#!/usr/bin/env bash\necho "$@" >> "{_posix(log)}"\n')
    shim.chmod(0o755)
    env = {**os.environ, "PATH": _posix(bindir) + os.pathsep + os.environ.get("PATH", ""),
           "LS_EXTRAS": extras, "LS_VERSION": version}
    r = subprocess.run(
        [BASH, "--noprofile", "--norc", "-eo", "pipefail", "-c", _step("Install lake-sift")],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
    )
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    if not ok:
        assert not log.exists() or "install --quiet lake-sift" not in log.read_text()


# --- cell values never reach the job log, job summary or PR comment --------------------------

SECRET = "s3cr3t-cell-value"


def _secret_pair(tmp_path):
    pq.write_table(pa.table({"id": [1, 2], "v": ["x", SECRET]}), tmp_path / "s1.parquet")
    pq.write_table(pa.table({"id": [1, 3], "v": [SECRET, "y"]}), tmp_path / "s2.parquet")


def test_report_and_summary_carry_no_values(runner, tmp_path):
    _secret_pair(tmp_path)
    code, out, text = runner(left="s1.parquet", right="s2.parquet", fail_on_diff="false")
    assert code == 0 and out["exit_code"] == "1"
    summary = (tmp_path / "gh_summary").read_text(encoding="utf-8")
    assert SECRET not in text and SECRET not in summary
    assert "id=1" in summary and "***" in summary


def test_a_lake_sift_that_cannot_mask_reports_counts_only(runner, tmp_path):
    """An older lake-sift (no --show-values) prints values, so the action asks it for the
    summary only."""
    _secret_pair(tmp_path)
    shim = tmp_path / "bin" / "lake-sift"
    shim.write_text(
        "#!/usr/bin/env bash\n"
        'for a in "$@"; do\n'
        '  if [ "$a" = "--show-values" ]; then echo "No such option: --show-values" >&2; exit 2; fi\n'
        "done\n"
        f'exec "{_posix(sys.executable)}" -m lakesift.cli --show-values "$@"\n'
    )
    code, out, text = runner(left="s1.parquet", right="s2.parquet", fail_on_diff="false")
    assert out["exit_code"] == "1"
    summary = (tmp_path / "gh_summary").read_text(encoding="utf-8")
    assert SECRET not in summary and "Sample changes" not in summary
    assert "| ➕ added rows | 1 |" in summary


def test_mask_detection_does_not_read_the_help_screen(runner, tmp_path):
    """Whether lake-sift can mask is asked of the CLI, not read off its help screen.

    Regression: on GitHub runners (GITHUB_ACTIONS / FORCE_COLOR set) typer forces terminal
    output and rich colours `--show-values` in three pieces, so the literal the action
    matched was not in the help screen and a lake-sift that masks values was asked for
    --summary. The shim prints that coloured help, and supports the flag; the report must
    keep its sample rows.
    """
    _secret_pair(tmp_path)
    shim = tmp_path / "bin" / "lake-sift"
    coloured = "\\x1b[1;36m-\\x1b[0m\\x1b[1;36m-show\\x1b[0m\\x1b[1;36m-values\\x1b[0m"
    shim.write_text(
        "#!/usr/bin/env bash\n"
        'if [ "$1" = "--help" ]; then\n'
        f"  printf ' {coloured}   Print cell values.\\n'; exit 0\n"
        "fi\n"
        f'exec "{_posix(sys.executable)}" -m lakesift.cli "$@"\n'
    )
    help_out = subprocess.run([BASH, "-c", f'"{_posix(shim)}" --help'], capture_output=True).stdout
    assert b"\x1b[1;36m-show" in help_out and b"--show-values" not in help_out
    code, out, text = runner(left="s1.parquet", right="s2.parquet", fail_on_diff="false")
    assert out["exit_code"] == "1"
    summary = (tmp_path / "gh_summary").read_text(encoding="utf-8")
    assert "Sample changes" in summary and "cannot mask" not in text
    assert SECRET not in summary


def test_job_log_carries_no_value_from_an_engine_error(runner, tmp_path):
    """A key typed differently on each side used to fail inside DuckDB with an error that
    quoted the cell value, and that error went to the job log."""
    pq.write_table(pa.table({"id": [SECRET, "2"], "v": [1, 2]}), tmp_path / "t1.parquet")
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "v": [1, 2]}), tmp_path / "t2.parquet")
    code, out, text = runner(left="t1.parquet", right="t2.parquet")
    assert code != 0 and out["exit_code"] == "2"
    assert SECRET not in text
    assert "incompatible types" in text
