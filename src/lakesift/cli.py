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

"""CLI (typer) — a thin wrapper over the library API `diff()`.

Exit-code convention: 0 = identical, 1 = differences found, 2 = error (comparison
not possible).
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Optional

import typer
from rich.console import Console
from rich.markup import escape

from lakesift import __version__
from lakesift.core import DiffError, diff, schema_diff
from lakesift.preview import preview as preview_diff
from lakesift.redact import error_text
from lakesift.render.human import render_human, render_preview_human
from lakesift.render.markdown import render_markdown, render_preview_markdown
from lakesift.sources.base import Source
from lakesift.sources.delta import DeltaSource
from lakesift.sources.iceberg import IcebergSource
from lakesift.sources.parquet import ParquetSource
from lakesift.sources.sql import SqlSchemaSource

app = typer.Typer(
    add_completion=False,
    help="Diff two datasets at the cell level (Parquet · Iceberg · Delta · PostgreSQL · Redshift · Databricks).",
    epilog="Run `lake-sift batch TABLES.ini` to compare many pairs of tables at once, and "
    "`lake-sift web` to launch the web UI (needs `pip install lake-sift[web]`).",
)

_ICEBERG_PREFIX = "iceberg:"
_DELTA_PREFIX = "delta:"
_SQL_PREFIX = "sql:"
_POSTGRES_PREFIX = "postgres:"
_REDSHIFT_PREFIX = "redshift:"
_DATABRICKS_PREFIX = "databricks:"


def _split(value: Optional[str]) -> Optional[list[str]]:
    if not value:
        return None
    return [c.strip() for c in value.split(",") if c.strip()]


def _columns(option: str, value: Optional[str]) -> Optional[list[str]]:
    """A comma-separated column list. An empty one is an error, not "option not given": a CI
    variable that was never set would otherwise turn the option off unnoticed."""
    if value is None:
        return None
    names = _split(value)
    if not names or (option == "--deleted-flag" and len(names) > 1):
        raise DiffError(f"{option} needs {'one column' if option == '--deleted-flag' else 'a column'}, "
                        f"got {value!r}")
    return names


def _pairs(option: str, values: Optional[list[str]]) -> Optional[list[tuple[str, str]]]:
    """`OLD=NEW` entries, each possibly several separated by commas."""
    out = []
    for value in values or []:
        for item in _split(value) or [""]:
            old, sep, new = item.partition("=")
            if not sep or not old.strip() or not new.strip():
                raise DiffError(f"{option} must be OLD=NEW: {item!r}")
            out.append((old.strip(), new.strip()))
    return out or None


def _changed_after(value: Optional[str]) -> Optional[tuple[str, str]]:
    if value is None:
        return None
    col, sep, when = value.rpartition("=")
    if not sep or not col.strip() or not when.strip():
        raise DiffError(f"--changed-after must be COLUMN=TIME: {value!r}")
    return col.strip(), when.strip()


def _source(spec: str, *, upstreams: Optional[dict[str, str]] = None, dialect: str = "duckdb") -> Source:
    """Resolve an operand string into a Source.

    - `iceberg:<catalog>/<namespace>.<table>[@<snapshot_id>]` -> IcebergSource
      (catalog connection details are read from PyIceberg's standard config,
      `~/.pyiceberg.yaml`/env)
    - `delta:<path-or-uri>[@<version>]` -> DeltaSource (local path or a URI such as s3://)
    - `sql:<path-to-.sql-file>` -> SqlSchemaSource (predicted output schema; needs
      `--upstream NAME=SOURCE` for each table the query reads; --schema-only only)
    - `postgres:[<service>/][<schema>.]<table>` -> PostgresSource (connection from the
      PG* environment variables, pg_service.conf and .pgpass; never from the operand)
    - `redshift:[<service>/][<schema>.]<table>` -> RedshiftSource (connection from the
      REDSHIFT_* environment variables or pg_service.conf)
    - `databricks:[<profile>/]<catalog>.<schema>.<table>[@<version>]` -> DatabricksSource
      (connection from the DATABRICKS_* environment variables or .databrickscfg)
    - anything else -> ParquetSource (file path or glob)
    """
    if spec.startswith(_POSTGRES_PREFIX):
        return _postgres_source(spec[len(_POSTGRES_PREFIX):])
    if spec.startswith(_REDSHIFT_PREFIX):
        return _redshift_source(spec[len(_REDSHIFT_PREFIX):])
    if spec.startswith(_DATABRICKS_PREFIX):
        return _databricks_source(spec[len(_DATABRICKS_PREFIX):])
    if spec.startswith(_ICEBERG_PREFIX):
        return _iceberg_source(spec[len(_ICEBERG_PREFIX):])
    if spec.startswith(_DELTA_PREFIX):
        return _delta_source(spec[len(_DELTA_PREFIX):])
    if spec.startswith(_SQL_PREFIX):
        return _sql_source(spec[len(_SQL_PREFIX):], upstreams or {}, dialect)
    return ParquetSource(spec)


def _postgres_source(rest: str) -> Source:
    from lakesift.sources.postgres import PostgresSource, PostgresSpecError

    try:
        return PostgresSource.from_spec(rest)
    except PostgresSpecError as e:
        raise DiffError(f"PostgreSQL source format: postgres:[<service>/][<schema>.]<table> ({e})")


def _redshift_source(rest: str) -> Source:
    from lakesift.sources.redshift import RedshiftSource, RedshiftSpecError

    try:
        return RedshiftSource.from_spec(rest)
    except RedshiftSpecError as e:
        raise DiffError(f"Redshift source format: redshift:[<service>/][<schema>.]<table> ({e})")


def _databricks_source(rest: str) -> Source:
    from lakesift.sources.databricks import DatabricksSource, DatabricksSpecError

    try:
        return DatabricksSource.from_spec(rest)
    except DatabricksSpecError as e:
        raise DiffError("Databricks source format: "
                        f"databricks:[<profile>/]<catalog>.<schema>.<table>[@<version>] ({e})")


def _parse_upstreams(items: Optional[list[str]]) -> dict[str, str]:
    """`--upstream NAME=SOURCE` entries -> {name: source-spec}. SOURCE is itself an
    operand spec (Parquet path, iceberg:…, delta:…)."""
    out: dict[str, str] = {}
    for item in items or []:
        name, sep, spec = item.partition("=")
        name, spec = name.strip(), spec.strip()
        if not sep or not name or not spec:
            raise DiffError(f"--upstream must be NAME=SOURCE: {item!r}")
        out[name] = spec
    return out


def _sql_source(rest: str, upstreams: dict[str, str], dialect: str) -> SqlSchemaSource:
    if not rest:
        raise DiffError("SQL source format: sql:<path-to-.sql-file>")
    if not upstreams:
        raise DiffError(
            "sql: source needs at least one --upstream NAME=SOURCE (the query's input tables)."
        )
    try:
        sql_text = Path(rest).read_text(encoding="utf-8")
    except OSError as e:
        raise DiffError(f"cannot read SQL file {rest!r}: {e}")
    resolved = {name: _source(spec) for name, spec in upstreams.items()}
    return SqlSchemaSource(sql_text, resolved, dialect=dialect)


def _split_ref(rest: str, what: str) -> tuple[str, str | None]:
    """Split a `body@token` operand on the last '@'.

    Returns `(body, token)`, or `(rest, None)` when there is no '@'. A trailing '@'
    with nothing after it (empty token) is a usage error.
    """
    if "@" not in rest:
        return rest, None
    body, _, token = rest.rpartition("@")
    if not token:
        raise DiffError(f"{what} after '@' is empty.")
    return body, token


def _iceberg_source(rest: str) -> IcebergSource:
    # After '@': an integer is a snapshot id, anything else is a branch/tag ref name.
    # A trailing '^' (e.g. @^, @1042^, @main^) means "the parent of that snapshot".
    rest, token = _split_ref(rest, "Iceberg ref/snapshot")
    snapshot_id: int | None = None
    ref: str | None = None
    parent = False
    if token is not None:
        if token.endswith("^"):
            parent = True
            token = token[:-1] or None  # bare '@^' -> parent of the current snapshot
        if token is not None:
            try:
                snapshot_id = int(token)
            except ValueError:
                ref = token  # non-integer -> a branch or tag name
    catalog, sep, identifier = rest.partition("/")
    if not sep or not catalog or not identifier:
        raise DiffError(
            "Iceberg source format: "
            "iceberg:<catalog>/<namespace>.<table>[@<snapshot_id-or-ref>[^]]"
        )
    return IcebergSource.from_catalog(
        catalog, identifier, snapshot_id=snapshot_id, ref=ref, parent=parent
    )


def _delta_source(rest: str) -> DeltaSource:
    rest, token = _split_ref(rest, "Delta version")
    version: int | None = None
    if token is not None:
        try:
            version = int(token)
        except ValueError:
            raise DiffError(f"Delta version must be an integer: {token!r}")
    if not rest:
        raise DiffError("Delta source format: delta:<path-or-uri>[@<version>]")
    return DeltaSource(rest, version=version)


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"lake-sift {__version__}")
        raise typer.Exit()


@app.command()
def main(
    left: str = typer.Argument(
        ...,
        help="Base (before) source: Parquet path · iceberg:<catalog>/<ns>.<table>[@<snap|ref>[^]] · delta:<path>[@<ver>] · postgres:[<service>/][<schema>.]<table> · redshift:[<service>/][<schema>.]<table> · databricks:[<profile>/]<catalog>.<schema>.<table>[@<ver>]",
    ),
    right: str = typer.Argument(
        ...,
        help="Compared (after) source: Parquet path · iceberg:<catalog>/<ns>.<table>[@<snap|ref>[^]] · delta:<path>[@<ver>] · postgres:[<service>/][<schema>.]<table> · redshift:[<service>/][<schema>.]<table> · databricks:[<profile>/]<catalog>.<schema>.<table>[@<ver>]",
    ),
    key: Optional[str] = typer.Option(None, "--key", "-k", help="Row identity key (comma-separated)"),
    exclude: Optional[str] = typer.Option(None, "--exclude", "-x", help="Columns to exclude from comparison (comma-separated; * ? [..] are patterns)"),
    columns: Optional[str] = typer.Option(None, "--columns", "-c", help="Compare only these columns"),
    json_out: bool = typer.Option(False, "--json", help="Machine-readable JSON output"),
    markdown: bool = typer.Option(
        False, "--markdown", help="Markdown report (for PR comments / CI step summaries)"
    ),
    summary: bool = typer.Option(False, "--summary", help="Print the summary only"),
    schema_only: bool = typer.Option(
        False,
        "--schema-only",
        help="Compare only schemas, reading no data (no --key needed). A pre-execution / "
        "contract gate: catch added/removed/retyped columns without materializing rows.",
    ),
    preview: bool = typer.Option(
        False,
        "--preview",
        help="Estimate the diff's blast radius from table metadata alone, reading no data "
        "(Iceberg). Shows what a full diff would cost and proves what it cannot find. "
        "--key is optional but unlocks the key-range proofs.",
    ),
    structural_only: bool = typer.Option(
        False,
        "--structural-only",
        help="With --schema-only, compare column presence only (ignore type changes); "
        "appropriate when one side's types are best-effort predictions (a sql: source).",
    ),
    upstream: Optional[list[str]] = typer.Option(
        None,
        "--upstream",
        "-u",
        help="NAME=SOURCE input table for a sql: operand (repeatable); SOURCE is a "
        "Parquet path / iceberg: / delta: spec.",
    ),
    sql_dialect: str = typer.Option(
        "duckdb", "--sql-dialect", help="SQL dialect for a sql: operand (SQLGlot dialect name)."
    ),
    allow_duplicates: bool = typer.Option(False, "--allow-duplicates", help="Allow duplicate keys: rows of a repeated key are compared as a multiset (surplus rows reported as removed/added)"),
    tolerance: Optional[float] = typer.Option(
        None, "--tolerance", "-t", help="Numeric tolerance (equal when abs(l-r) <= tol)"
    ),
    ignore_case: bool = typer.Option(
        False, "--ignore-case", "-i", help="Case-insensitive comparison for text columns"
    ),
    memory_limit: str = typer.Option(
        "2GB", "--memory-limit",
        help="Cap the engine's memory (e.g. 1GB, 8GB); beyond it work spills to the temp "
        "directory. 'none' = DuckDB default (80%% of RAM)",
    ),
    engine: str = typer.Option(
        "auto", "--engine",
        help="sql: compare every row in DuckDB. bucket: checksum both sides by key bucket first "
        "and compare only the rows of differing buckets (same result; the join holds only "
        "those rows; a database computes the checksums itself and sends only those rows). "
        "Pairs the bucket engine cannot fingerprint go to the sql engine; the output says so. "
        "auto (default): bucket when a side is a database, else sql.",
    ),
    explain: bool = typer.Option(
        True, "--explain/--no-explain",
        help="Name possible causes of the differences (a constant time offset, cut text, "
        "trailing whitespace, case, lost decimals, NULL against an empty string) with how many "
        "cells fit each. They still count as differences. Reads the changed cells once more.",
    ),
    rename: Optional[list[str]] = typer.Option(
        None, "--rename",
        help="OLD=NEW: the left side's column OLD is compared with the right side's NEW "
        "(repeatable, or comma-separated). Every other option uses NEW.",
    ),
    json_columns: Optional[str] = typer.Option(
        None, "--json-columns",
        help="Text columns holding JSON: values that differ only in key order and whitespace "
        "are equal (comma-separated)",
    ),
    latest_by: Optional[str] = typer.Option(
        None, "--latest-by",
        help="For a CDC copy: of the rows with the same key, compare only the one with the "
        "highest value of these columns (comma-separated, e.g. commit time, log position). "
        "Applies to each side that has them. A tie is an error.",
    ),
    deleted_flag: Optional[str] = typer.Option(
        None, "--deleted-flag",
        help="For a CDC copy: leave out rows marked as deleted in this column (boolean, 0/1, or "
        "the text true/false), after --latest-by. Applies to each side that has it.",
    ),
    changed_after: Optional[str] = typer.Option(
        None, "--changed-after",
        help="COLUMN=TIME: set aside keys the left side (the source) changed after TIME, which "
        "the copy may not have yet, and report them apart. UTC unless TIME has an offset.",
    ),
    allow_unverified_masking: bool = typer.Option(
        False, "--allow-unverified-masking",
        help="For a Redshift user who cannot see masking policies: you state that no value is masked "
        "for this user, and every report says that this was not verified. Without it such a "
        "comparison is an error. A masking policy or row-level security that lake-sift sees is "
        "an error in any case.",
    ),
    sample: Optional[int] = typer.Option(
        None, "--sample", "-n", min=0, help="Max rows to show per change kind in human output"
    ),
    show_values: bool = typer.Option(
        False,
        "--show-values",
        help="Print cell values. By default only keys, column names and counts are shown "
        "and every other value is masked as ***. Keep it off for anything that leaves your "
        "machine (CI logs, PR comments, shared files).",
    ),
    top: int = typer.Option(
        5, "--top", min=0, help="Show the top K columns by changed cells (0 = off)"
    ),
    version: Optional[bool] = typer.Option(
        None,
        "--version",
        callback=_version_callback,
        is_eager=True,
        help="Show the version and exit.",
    ),
) -> None:
    """Diff two datasets at the cell level (Parquet, Iceberg, Delta, PostgreSQL, Redshift, Databricks).

    For a reproducible diff, pin an immutable point in time on each side: a Parquet
    file, an Iceberg snapshot id (@1042), or a Delta version (@12). A moving Iceberg
    branch/tag (@main) advances with concurrent writes, so reserve it for the
    isolated staging branch in Write-Audit-Publish. Append '^' to an Iceberg operand
    (@^, @1042^, @main^) to reference that snapshot's parent: diff the current
    snapshot against its parent to isolate exactly what the last commit changed.
    """
    try:
        _main(**locals())
    except KeyboardInterrupt:
        # An interrupted run compared nothing to the end. Left to click/typer, Ctrl-C exits
        # 1 ("differences") or 130 depending on their versions; it is an error (2).
        Console(stderr=True).print("[red]error:[/red] interrupted; the comparison did not finish.")
        raise typer.Exit(code=2)


def _main(
    *,
    left: str,
    right: str,
    key: Optional[str],
    exclude: Optional[str],
    columns: Optional[str],
    json_out: bool,
    markdown: bool,
    summary: bool,
    schema_only: bool,
    preview: bool,
    structural_only: bool,
    upstream: Optional[list[str]],
    sql_dialect: str,
    allow_duplicates: bool,
    tolerance: Optional[float],
    ignore_case: bool,
    memory_limit: str,
    engine: str,
    explain: bool,
    rename: Optional[list[str]],
    json_columns: Optional[str],
    latest_by: Optional[str],
    deleted_flag: Optional[str],
    changed_after: Optional[str],
    allow_unverified_masking: bool,
    sample: Optional[int],
    show_values: bool,
    top: int,
    version: Optional[bool],
) -> None:
    console = Console()
    err = Console(stderr=True)

    keys = _split(key)
    if not schema_only and not preview and not keys:
        err.print("[red]error:[/red] --key is required (unless --schema-only or --preview).")
        raise typer.Exit(code=2)
    if schema_only and preview:
        err.print("[red]error:[/red] --schema-only and --preview cannot be combined.")
        raise typer.Exit(code=2)

    given = [name for name, value in (
        ("--rename", rename), ("--json-columns", json_columns), ("--latest-by", latest_by),
        ("--deleted-flag", deleted_flag), ("--changed-after", changed_after)) if value is not None and value != []]
    if allow_unverified_masking:
        given.append("--allow-unverified-masking")
    if given and (schema_only or preview):
        err.print(f"[red]error:[/red] {', '.join(given)} cannot be combined with "
                  f"{'--schema-only' if schema_only else '--preview'}.")
        raise typer.Exit(code=2)

    # --preview reads no data and owns no connection, so it renders and exits on its own.
    if preview:
        try:
            p = preview_diff(_source(left), _source(right), key=keys)
        except Exception as e:
            err.print(f"[red]error:[/red] {escape(error_text(e, show_values))}")
            raise typer.Exit(code=2)
        try:
            if json_out:
                sys.stdout.write(p.to_json(show_values=show_values) + "\n")
            elif markdown:
                sys.stdout.write(render_preview_markdown(p, show_values=show_values))
            else:
                render_preview_human(p, console=console, show_values=show_values)
        except Exception as e:
            err.print(
                "[red]error:[/red] failed while writing results (output is incomplete): "
                + escape(error_text(e, show_values))
            )
            raise typer.Exit(code=2)
        # 0 only when the sides are provably identical; otherwise they *may* differ.
        raise typer.Exit(code=0 if p.is_empty() else 1)

    try:
        upstreams = _parse_upstreams(upstream)
        if schema_only:
            # Schema-only: no key, no data read, other comparison options don't apply.
            result = schema_diff(
                _source(left, upstreams=upstreams, dialect=sql_dialect),
                _source(right, upstreams=upstreams, dialect=sql_dialect),
                compare_types=not structural_only,
            )
        else:
            result = diff(
                left=_source(left),
                right=_source(right),
                key=keys,
                exclude=_split(exclude),
                columns=_split(columns),
                allow_duplicates=allow_duplicates,
                tolerance=tolerance,
                ignore_case=ignore_case,
                memory_limit=None if memory_limit.strip().lower() == "none" else memory_limit,
                engine=engine,
                explain=explain,
                rename=_pairs("--rename", rename),
                json_columns=_columns("--json-columns", json_columns),
                latest_by=_columns("--latest-by", latest_by),
                deleted_flag=None if deleted_flag is None else _columns("--deleted-flag", deleted_flag)[0],
                changed_after=_changed_after(changed_after),
                allow_unverified_masking=allow_unverified_masking,
            )
    except Exception as e:
        # DiffError is the expected case; any other exception (read failures, etc.) is
        # also treated as comparison-not-possible and mapped to exit code 2.
        err.print(f"[red]error:[/red] {escape(_memory_hint(e, memory_limit) + error_text(e, show_values))}")
        raise typer.Exit(code=2)

    _report_engine(err, getattr(result, "engine", None))

    # Only override the renderer's default row cap when --sample was given.
    row_cap = {} if sample is None else {"max_rows": sample}

    # result owns a live connection — close it for sure with `with`. Rows are streamed while
    # rendering, so a read can still fail here; that is an error (2), never "differences"
    # (1) — a CI gate must not mistake a broken run for a diff.
    try:
        with result:
            inputs = None
            if json_out:
                # Stream rows/cells one at a time (bypassing rich buffering/coloring). The
                # input check is the JSON's last field, taken after every row was written.
                inputs = result.write_json(sys.stdout, show_values=show_values)
                sys.stdout.write("\n")
            elif markdown:
                sys.stdout.write(
                    render_markdown(
                        result,
                        summary_only=summary,
                        top_columns=top,
                        show_values=show_values,
                        **row_cap,
                    )
                )
            else:
                render_human(
                    result,
                    console=console,
                    summary_only=summary,
                    top_columns=top,
                    show_values=show_values,
                    **row_cap,
                )
            empty = result.is_empty()
            if not json_out:
                inputs = result.check_inputs()
        _report_inputs(err, inputs)
    except Exception as e:
        err.print(
                "[red]error:[/red] failed while writing results (output is incomplete): "
                + escape(_memory_hint(e, memory_limit) + error_text(e, show_values))
            )
        raise typer.Exit(code=2)

    raise typer.Exit(code=0 if empty else 1)


def _memory_hint(e: Exception, limit: str) -> str:
    """What to do when DuckDB ran out of memory; its own advice is SQL one cannot run here."""
    import duckdb

    if not isinstance(e, duckdb.OutOfMemoryException) or "max_temp_directory_size" in str(e):
        return ""
    return f"not enough memory; raise --memory-limit (now {limit}). DuckDB said: "


# How a source says it reads its rows when every query sees one version ("read" of
# version_stamp); anything else may mix two versions when it changes unnoticed.
_READ_ONCE = ("once", "in one transaction", "at one version")


def _report_inputs(err: Console, inputs: Optional[dict]) -> None:
    for note in _input_notes(inputs):
        err.print(escape(f"note: {note}"))


def _input_notes(inputs: Optional[dict]) -> list[str]:
    """Stop with an error when an input changed during the comparison, or when one that is read
    more than once could not be checked; return which other inputs could not be."""
    if not inputs:
        return []
    if inputs["status"] == "changed":
        sides = [s for s in ("left", "right") if inputs[s].get("unchanged") is False]
        raise DiffError(
            f"the {' and '.join(sides)} input changed while it was being compared; the result "
            "may mix two versions of it. Compare inputs that are not being written."
        )
    for s in ("left", "right"):
        if inputs[s].get("unchanged") is None and inputs[s].get("read") not in _READ_ONCE:
            raise DiffError(
                f"the {s} input is read more than once and could not be checked for changes "
                f"during the comparison ({inputs[s].get('why')}); the result may mix two "
                "versions of it."
            )
    return [f"the {s} input was not checked for changes during the comparison: "
            f"{inputs[s].get('why')}"
            for s in ("left", "right") if inputs[s].get("unchanged") is None]


def _report_engine(err: Console, info: Optional[dict]) -> None:
    """Say on stderr which engine compared, when it was asked for or replaced (stdout stays
    the report; `--json` carries the same in its "engine" field)."""
    if not info or (info.get("requested") == "sql" and not info.get("database")):
        return
    line = f"engine: {info['used']}"
    if info.get("used") == "bucket":
        line += (f" ({info.get('differing_buckets')} of {info.get('buckets')} buckets differ; "
                 f"compared {info.get('rows_compared')})")
        by = info.get("fingerprint_by") or {}
        if "rust" in by.values() or info.get("rust_core"):
            line += "; fingerprints: " + ", ".join(f"{side} by {who}" for side, who in by.items())
        if info.get("rust_core"):
            line += f"; Rust core {info['rust_core']}"
        skipped = [f"{side} {how}" for side, how in (info.get("duplicate_key_check") or {}).items()
                   if how != "every row"]
        if skipped:
            line += f"; duplicate-key check: {', '.join(skipped)}"
    if info.get("reason"):
        line += f" - {info['reason']}"
    err.print(escape(line))
    db = info.get("database") or {}
    for label in ("left", "right"):
        if label in db:
            d = db[label]
            snap = d.get("snapshot") or {}
            how = (f"at {snap['isolation']}" if "version" in snap
                   else f"in one {snap.get('isolation', '?')} read-only transaction")
            err.print(escape(f"{label}: read {d.get('rows_read', 0)} row(s) from {d.get('source')} "
                             f"{how}"
                             + (" (snapshot shared by both sides)" if db.get("shared_snapshot")
                                else "")))


def _tolerate_console_encoding() -> None:
    """Print characters the console cannot encode as escapes instead of crashing.

    A Windows console in a legacy code page (cp949, cp1252, ...) cannot encode every
    character a help text or a cell value may hold; Python would raise UnicodeEncodeError
    and the run would end with exit 2."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(errors="backslashreplace")
            except (ValueError, OSError):
                pass


def main_entry() -> None:
    """Console entry point. Dispatches `lake-sift batch ...` to the comparison of many tables
    and `lake-sift web ...` to the web server, and leaves every other invocation to the Typer diff app, so `lake-sift <left> <right>` is
    unchanged. Kept out of the Typer app itself because the web UI is an optional extra
    (`lake-sift[web]`) that must not be imported for a plain diff."""
    _tolerate_console_encoding()
    argv = sys.argv[1:]
    if argv and argv[0] == "web":
        from lakesift.web.server import run as run_web

        run_web(argv[1:])
        return
    if argv and argv[0] == "batch":
        from lakesift.batch import run as run_batch

        run_batch(argv[1:])
        return
    app()


if __name__ == "__main__":  # pragma: no cover
    main_entry()
