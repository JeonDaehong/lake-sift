# Changelog

## Unreleased

The Redshift source was run against the real service for the first time, by hand.

### Added

- **`--allow-unverified-masking`** (`allow_unverified_masking` in Python and in a `batch` list) lets a
  Redshift user who cannot see masking policies compare, on your word that no value is masked. Without
  it such a user is refused, as before. Every report then says that this was not verified, in
  `"not_verified"` of the JSON. Policies that lake-sift can see, and row-level security, stay errors.

### Fixed

- Redshift tables with upper-case letters in a column name. Redshift folded such names, and the
  comparison ended in an error.
- Redshift float columns that hold NaN. Redshift compares a stored NaN differently than a constant one, so
  lake-sift did not recognise it and the comparison ended in an error. The self-check missed this
  because it asked about constants only; it now asks the way the rows of the table are read.
- The error for a Redshift table with a masking policy or row-level security names the reason when
  Redshift itself refuses the table.

## 0.7.1 — 2026-12-30

Compares many tables in one run. How a single pair is compared has not changed since 0.7.0.

### Before you upgrade

- **PyArrow 14.0.1 or later is required** (before: 14.0.0). PyArrow 14.0.0 and older can run code from
  a crafted file (CVE-2023-47248).
- **The `iceberg` extra needs PyArrow 17 or later and the `delta` extra PyArrow 16 or later.** With an
  older one these sources ended in an error, not in a wrong result. Plain Parquet files and
  PostgreSQL work from 14.0.1.
- `pip install -U "lake-sift[iceberg,delta]"` updates PyArrow where needed. An environment that pins
  an older PyArrow has to raise the pin first.
- `batch` as the first word is now a command. Write a path of that name as `./batch`.

### Added

- **`lake-sift batch TABLES.ini`** compares a list of table pairs in one run and reports on one page
  which are equal, which differ and which could not be checked. One table that could not be checked
  makes the exit code 2, and the others are still compared. Two empty tables are "not checked" unless
  `allow-empty` says that is right; comparing a single pair is unchanged. `--memory-limit` is for all
  tables together. See [docs/batch.md](docs/batch.md).
- **`--results DIR`** keeps the result of every table, and **`--resume`** goes on after an
  interruption: a table is not compared again while its inputs, options and the versions of
  lake-sift and its libraries are the same. PostgreSQL, Redshift and Databricks tables are always
  compared again. For local files only size and times are looked at. For files on S3 the check was
  tested with a local stand-in, not yet with a real bucket.
- **`group-by`** in the list counts the rows of both sides per day or value of a column and names days
  without rows.
- `diff(..., threads=N, group_by=COLUMN)`, `DiffResult.row_counts()` and `DiffResult.groups` in the
  Python API.

## 0.7.0 — 2026-12-29

### BREAKING — read this before upgrading

Each item changes what an existing command prints or returns. All of them fix a wrong or unsafe
result; none removes a flag.

1. **`--allow-duplicates` compares repeated keys as multisets** (a726fa7).
   Before: a row present twice on one side and once on the other could be reported as *identical*
   (exit 0), and reordered duplicates showed up as cell changes. Now rows of a repeated key are
   compared as a multiset: surplus rows are reported as removed/added rows, never as cell changes.
   *Migrate:* if a CI gate relied on duplicates passing, expect exit 1 where the data really
   differs. Counts of "changed cells" for duplicated keys move to "added/removed".
2. **A NULL in a key column is an error (exit 2)** (caf248c).
   Before: NULL-key rows were paired with unrelated NULL-key rows on the other side.
   *Migrate:* filter (`WHERE key IS NOT NULL`) or fill NULL keys before diffing, or choose a key
   without NULLs.
3. **The DuckDB session time zone is pinned to UTC** (075f5f8).
   Before: TIMESTAMP vs TIMESTAMPTZ comparisons and printed TIMESTAMPTZ values depended on the
   machine's time zone. Now a naive TIMESTAMP is read as UTC everywhere.
   *Migrate:* if your naive timestamps are local time, convert them (`col AT TIME ZONE '...'`)
   before comparing with a TIMESTAMPTZ column; expect printed TIMESTAMPTZ values in UTC.
4. **Web UI refuses cross-site POSTs (403) and, on loopback, foreign Host headers (400)** (bfce409).
   *Migrate:* if you put the UI behind a reverse proxy, forward the original `Host` and keep the
   same origin; scripts that POST to the UI must send a same-origin `Origin`/`Referer` or none.
5. **`--json` writes NaN/Infinity as the strings `"NaN"`, `"Infinity"`, `"-Infinity"`** (bd658d3).
   Before: bare `NaN` tokens made the output invalid JSON (jq and most parsers failed).
   *Migrate:* consumers that parsed with a lenient parser and expected float NaN should map these
   strings back.
6. **Markdown (PR comment) samples are inside a code fence** (d4e0bd5).
   Before: values were rendered as Markdown, so `@name` pinged people and `</details>` broke the
   comment. *Migrate:* scripts scraping the comment should read the fenced `text` block.
7. **An invalid `--tolerance` (NaN, infinite, negative) is an error (exit 2)** (6392974).
   Before: an opaque SQL error, or every value silently reported as different.

8. **Cell values are masked by default in every diff report** (human, `--markdown`, `--json`,
   `--preview`, the web UI and its `/runs/<id>/json`, the GitHub Action's log, job summary and PR
   comment). Error messages are masked on a best-effort basis: single-quoted text in errors from
   DuckDB, Arrow or a table library is replaced by `'***'` (on stderr, in the Action log and in
   the web UI's stored and shown errors); a value printed without quotes is not caught. Before: every report printed the old and new value of each changed cell and every
   column of each added/removed row, so CI logs, PR comments and the web history database carried
   the data itself. Now only keys, column names and counts are shown: added/removed rows keep their
   key columns, changed cells read `[key] column: *** → ***` (a NULL stays `None`), `--json` has
   `"values": "masked"` with `"***"` in place of values and key-only added/removed rows, and
   `--preview` names partition columns without their values. Values are masked, not hashed.
   `--show-values` prints them (CLI); `lake-sift web --show-values` stores and shows them; the
   Action has no way to turn them on, and with a lake-sift too old to mask it reports counts only.
   The web UI stores masked values for new runs and hides values in runs already in the history
   file without deleting them. The library's `to_dict()` / `to_json()` / `write_json()` and the
   renderers take `show_values=` and default to masked; `result.added` / `removed` /
   `changed_cells` still yield raw values.
   *Migrate:* scripts that read values from `--json` or the Markdown report add `--show-values`
   (locally); keep it out of CI. Keys are still printed: if a key is personal data, use a
   surrogate key.

9. **Columns of different numeric or temporal types are compared exactly.**
   Before: DuckDB compared `BIGINT` with `DOUBLE` (and `DECIMAL` with `DOUBLE`, `HUGEINT` with
   `UHUGEINT`) as doubles, so `2^53 + 1` equalled `2^53`: in value columns, in key joins (rows
   paired that should not), with duplicate keys and under `--tolerance`. Now two values of
   different types are equal only when each converts to the other's type and back unchanged.
   Under `--tolerance`, an integer or decimal against a float is within tolerance when the exact
   difference of the stored values is at most the tolerance (`2^53 + 1` is within `1` of the
   double `2^53`, not within `0.5`).
   *Migrate:* expect more changed cells, or added/removed rows instead of pairs, where a column
   changed type and the values really differ.
10. **Nanosecond timestamps with a time zone keep their nanoseconds.**
   Before: they were read as `TIMESTAMPTZ` (microseconds), so values 1 ns apart compared equal.
   Now they are compared as UTC `TIMESTAMP_NS`, and the schema reports that type. From remote
   Parquet they are refused (exit 2). *Migrate:* download such files before diffing.
11. **Nanosecond values print in full.** `TIMESTAMP_NS` and `TIME_NS` values are text in every
   output and in `changed_cells` / `added` / `removed` (a `str` subclass, `ExactText`), since
   Python's `datetime` and `time` stop at microseconds. Before: both sides of a 1 ns change
   printed the same value.

Also changed in this release (behavior, not format):

12. **Plain value display** (fafc322): human and Markdown output print timestamps, dates, decimals
   and UUIDs as plain text (`2024-01-01 00:00:00`, `1.50`) instead of Python reprs
   (`datetime.datetime(2024, 1, 1, 0, 0)`, `Decimal('1.50')`). Strings stay quoted.
13. **Engine memory is capped at 2GB by default and spills to disk** (548f5e8). Large diffs that
   used to hold everything in RAM (3.8 GB for 10M rows measured) now stay under the cap and may be
   ~20% slower. *Migrate:* `--memory-limit 8GB` (or `none` for DuckDB's 80%-of-RAM default) to
   trade memory for speed.
14. **DuckDB 1.5 or later is required** (was 0.10). With older versions some equal timestamps were
   reported as changed and some commands failed. *Migrate:* `pip install -U lake-sift` upgrades
   DuckDB; remove a pin on an older one.

### Fixed (no change in output format)

- With DuckDB 2.0, a changed row whose key is `NaN` could be missed in Parquet files, and
  `--engine bucket` could then report tables that differ as *identical* (exit 0). So could the
  default engine with `--allow-duplicates` and a key of several columns; without them it could
  count too few changed rows. Many writers (pyarrow, polars) leave `NaN` out of the minimum and
  maximum a Parquet file records, and DuckDB 2.0 skips rows by those numbers. DuckDB 1.5 does not.
- With DuckDB 1.5, Parquet files were loaded whole before the comparison and memory went far past
  `--memory-limit`. Now each query reads the files, as with DuckDB 2.0. Two files of 20M rows under
  the 2 GB limit, DuckDB 1.5.6: 9.9 GB peak and 22 s before, 3.0 GB and 5.5 s now. With DuckDB 1.5
  a glob of very many small files gets slower.
- Iceberg tables whose files need nothing from PyIceberg are compared faster and with less memory:
  DuckDB then reads the data files itself. 10M rows in 200 files, DuckDB 1.5.6: 1.7 s and 1.5 GB,
  through PyIceberg 3.3 s and 2.6 GB. That is a table on a local disk, in Parquet, without delete
  files, whose every file has the current columns (field ids, names, types), all of plain types.
  Any other table is read through PyIceberg as before. The JSON's `"engine"` field says which way
  each side was read and why (`"read"`).
- When DuckDB runs out of memory, the comparison starts over with half the threads, down to one,
  instead of failing at once (exit 2). Not when a side is a database, which would be read twice.
- lake-sift runs that spilled to disk at the same time shared one directory, and with DuckDB 1.5
  they crashed. Each run now has a directory of its own in the system's temp directory, readable
  by its user only, and removes it when it ends, fails or is interrupted. `--memory-limit none`
  spills there too, no longer to `.tmp` in the current directory.
- Used from `python -c`, a notebook or a prompt, a comparison of more than about two seconds could
  print DuckDB's progress bar to stdout, in the middle of JSON written there. The `lake-sift`
  command did not.
- An Iceberg snapshot with equality delete files is an error (exit 2) that says so, instead of
  PyIceberg's raw message. PyIceberg cannot apply them, so its rows cannot be read exactly.
- A `DECIMAL` compared with a `FLOAT` or `DOUBLE` went through DuckDB's casts between them,
  which are not exact: `DECIMAL(20,18)` `0.100000000000000000` equalled the double `0.1` (whose
  value is `0.1000000000000000055…`), also under `--tolerance`, and with DuckDB 1.x
  `DECIMAL(10,9)` `0.100000000` equalled the `FLOAT` `0.1`. Both conversions now use exact digits.
  (On `main` in between, a `DECIMAL` with no digits before the point, such as `DECIMAL(18,18)`,
  was reported as different from the equal `DOUBLE`; fixed.)
- A `TIMESTAMP WITH TIME ZONE` compared with an equal `TIMESTAMP_NS` was reported as changed with
  DuckDB before 1.5.4, and so was an infinite `TIMESTAMP` against an equal `TIMESTAMP_NS` with
  any version.
- `--tolerance` between a `DECIMAL` or integer and a `FLOAT`/`DOUBLE` counted a value that does
  not convert to a double and back unchanged as within tolerance only when exactly equal, so
  `DECIMAL(38,18)` `62334734.7957` against its nearest double was reported different at any
  tolerance. The difference is now taken exactly.
- A `TIMESTAMP` outside years 1677-2262 compared with a `TIMESTAMP_NS` column ended the diff with
  a conversion error.
- With DuckDB 2.x, a diff of a Parquet file with a timestamp-with-zone column failed with
  `ResourceInUseException`.
- With DuckDB before 1.5.x, a Parquet `TIME` with nanosecond unit was read as microseconds, so
  values one nanosecond apart compared equal. Such a file is now refused (exit 2).
- `--tolerance` or `--ignore-case` with a LIST, STRUCT or MAP column failed with a binder error.
  They now apply to scalar columns only; nested columns are compared exactly.
- Iceberg `--preview` proved a pure append for a table with a NULL key, which a real diff refuses
  (exit 2). The key-range proofs now need every file to record zero NULLs in the key columns;
  `--json` has `bounds.key_may_be_null`.
- On a Windows console in a legacy code page (cp949), `--help` crashed with UnicodeEncodeError,
  and a value the console could not encode ended a diff with exit 2. Such characters now print
  as escapes.

- Iceberg `--preview` reported "proven identical" after a column was dropped and re-added with the
  same name and type (280e4d4).
- Iceberg `--preview` proved a pure append (0 changed rows) for a float key holding NaN: Iceberg
  leaves NaN out of float bounds, but a diff pairs NaN keys. Float bounds are now used only when
  the file records zero NaNs (PyIceberg's own writer records none, so float keys are never pruned
  for its tables).
- Iceberg `--preview` counted rows removed by merge-on-read deletes (position, equality, deletion
  vectors) into "provably added/removed", which are lower bounds. Files with deletes now count 0
  toward them.
- Iceberg `--preview` compared key bounds across a key column whose type differs between the sides.
- GitHub Action: an input that looks like an option or a subcommand (`left: --version`,
  `--help`, `web --help`) made lake-sift print a screen and exit 0, and the gate passed without a
  comparison. Values are now attached with `=` and the operands follow `--`; exit 0 or 1 counts
  only with a finished diff report; blank `left`/`right`/`key` and booleans other than
  `true`/`false` (`fail-on-diff: True` used to turn the gate off) fail the step; `extras` and
  `version` must be plain names and version numbers.
- Web UI: runs of a different scope shared a grid row and history strip with the full diff of
  the same two tables, so a schema-only "identical" run (or a run limited by `columns`,
  `exclude`, `tolerance`, `ignore_case`, `allow_duplicates`, another key, or a preview) painted
  the row green while the data differed. A comparison now includes its mode and options, shown
  as the row's scope. The preview run page printed the whole `partitions_touched` list instead
  of its count.
- A key column typed differently in kind on the two sides (text vs integer) was joined through
  DuckDB's implicit cast: `'01'` paired with `1`, and a value that did not convert failed with an
  error quoting it. It is now refused (exit 2) with only the column and types named.
- An interrupted run (Ctrl-C) exited 1 ("differences") or 130, depending on the click/typer
  version; it now exits 2.
- Iceberg `--schema-only` between snapshots compared the table's current schema instead of each
  snapshot's (2e31340).
- `--tolerance` treated NaN as equal to numbers and NaN/inf as different from themselves (7956c2f).
- A retyped column (`VARCHAR '01'` vs `INTEGER 1`) was compared through an implicit cast and
  reported equal (e923f2b).
- A failure while writing results exited 1 ("differences") instead of 2 (1d015ed).
- GitHub Action: inputs are passed through the environment instead of being interpolated into
  bash (script injection); exit codes other than 0/1 are errors; existing PR comments are found
  across pages (e7e1d49).

### Added

- Options for comparing a table with a copy that is stored differently: `--rename OLD=NEW`,
  patterns in `--exclude` (`'_etl_*'`), `--json-columns` (key order and whitespace do not count),
  `--latest-by` and `--deleted-flag` for a CDC copy that keeps every version of a row, and
  `--changed-after COLUMN=TIME`, which sets aside keys the source changed later and reports them
  apart. Also as arguments of `diff()`. A tie in `--latest-by`, a missing or doubly used column,
  and options that leave out every row are errors (exit 2).
- Every output counts what options left out or counted as equal, also when nothing else differs;
  the JSON has it under `"left_out"` and `"changed_after"`. This includes the existing
  `--exclude`, `--columns`, `--tolerance` and `--ignore-case`: with them, an equal result now reads
  "no differences in what was compared".
- The JSON's `"engine"` field has the number of rows each side has when the bucket scan ran (`"rows"`).
- Possible explanations of the differences, in every output and in the JSON (`"explanations"`):
  a constant time offset (and that it starts or ends somewhere), text cut to a length, values
  that differ only in trailing whitespace or case, lost decimals, `NULL` against an empty
  string, and keys that differ only in case or trailing whitespace. Each says how many of how
  many cells or keys fit. They still count as differences: no count and no exit code changes.
  Values stay hidden. `--no-explain` and `diff(explain=False)` leave them out.
  Fixed before any release: with millions of changed numbers they took far longer than the
  comparison (10M rows, `DECIMAL` against `DOUBLE`, 9.8M changed, DuckDB 1.5.6: 88 s, now 0.6 s).
- `--engine bucket` (CLI) and `diff(engine="bucket")`: a bucket checksum scan of both sides
  first, then the exact comparison of only the rows of the differing buckets. Same report,
  JSON and exit code as `--engine sql` (the default). Pairs the scan cannot fingerprint go to
  the SQL engine. The JSON has a new `"engine"` field saying which engine ran and why.
  Fixed before any release (the option has only been on `main`): with the same column types on
  both sides it could report *identical* (exit 0) for tables that differ, where `--engine sql`
  reported the difference. DuckDB's `hash()` gives some 128-bit values the same hash
  (`DECIMAL` of 19 or more digits, `HUGEINT`, `UUID`; 0 and -1, for example), and two rows of a
  bucket that had swapped the values of the last column could keep the bucket's checksum (7 in
  10^9 random swaps). The same defect could report distinct 128-bit keys as duplicates (exit 2).
  Between two PostgreSQL tables, texts that a nondeterministic collation treats as equal
  (`'a'` and `'A'`) counted as the same. With different timestamp or date types on the two
  sides, an infinite timestamp counted as equal to `NULL` and to the other infinity (the exit
  code was still 1, for the type change). If you ran `--engine bucket` from `main` on such data,
  run it again.
  When column types differ between two files, the scan hashes typed values instead of an md5 of
  their text (the JSON's `"fingerprint"` is then `"typed"`), and the duplicate key check runs in
  parts when the keys do not fit in `--memory-limit`.
- PostgreSQL tables and views as a source: `postgres:[<service>/][<schema>.]<table>`
  (`pip install "lake-sift[postgres]"`), against Parquet, Iceberg, Delta or another
  PostgreSQL table. The connection comes from the `PG*` environment variables, the service file
  and the password file, never from the command line. Sessions and transactions are read-only;
  each side is read in one `REPEATABLE READ` snapshot, shared by two tables on one server. The
  bucket scan runs inside PostgreSQL and only the rows of differing buckets are read. Columns
  with no exact type (`numeric` without precision and scale, `json`, arrays, `interval`, ...)
  are refused by name (exit 2) unless excluded.
- Redshift and Databricks tables as sources, **not yet verified against the real services**
  (written from their documentation, tested on stand-ins): `redshift:[<service>/][<schema>.]<table>`
  (`lake-sift[redshift]`) and `databricks:[<profile>/]<catalog>.<schema>.<table>[@<version>]`
  (`lake-sift[databricks]`). The service computes the bucket checksums; Redshift is read in one
  read-only transaction, Databricks at one Delta version. Row-level security, masked columns,
  views, a table replaced meanwhile, a result cut short, and a service that prints known values
  differently than documented are errors (exit 2).
- Comparing a Parquet file with a PostgreSQL table of 10M rows takes 8.5 s with a primary key and
  9.8 to 10.4 s without one. Duplicate keys are looked for in a query of their own, or not at all
  when a unique index already guarantees that there are none; the JSON's `"engine"` field says
  which (`"duplicate_key_check"`).
- `--engine bucket` told the keys of a file apart by 64-bit hashes when it looked for duplicates,
  so two different keys with one hash (about 1 run in 3,700 at 100M rows) would have ended as
  "has duplicate keys", exit 2. Such a finding is now confirmed on the keys themselves.
- An optional Rust core (`lakesift._rust`) computes the file side's checksums when a file is
  compared with a database. The wheels for Linux (x86_64, aarch64), macOS (arm64, x86_64) and
  Windows (x86_64) contain it; elsewhere `pip` installs a pure Python wheel. That scan then takes
  25 to 37% of the time (10M rows on 4 cores: 4.0 s to 1.4 s). The whole comparison gets faster
  only where the file side is the slower one. Without the module DuckDB computes the same numbers
  in SQL. The JSON's `"engine"` field says who computed each side (`"fingerprint_by"`) and why the
  Rust core was not used (`"rust_core"`). `LAKESIFT_RUST=0` turns it off. Building it from source
  needs `LAKESIFT_BUILD_RUST=1` and a Rust toolchain.
- `--engine auto` is the new default: `bucket` when a side is a database, else `sql` (so
  commands on files run as before).
- Parquet files with nanosecond timestamps with a time zone, given as a glob, left out files
  whose name starts with a dot, so their rows were missing from the comparison without a
  message. Every file DuckDB reads for the path is now read, and a directory works too.
- Inputs are checked for changes made during the comparison, by `diff()` as well as the CLI.
  `DiffResult.check_inputs()` returns `unchanged`, `changed` or `unchecked` per side, and
  `--json` ends with an `"inputs"` field that says the same, so a reader of the JSON alone can
  tell. A local Parquet file is checked by size and modification time, a remote one (`s3://`,
  `https://`, ...) by size and last-modified time, to the second; an Iceberg or Delta source
  keeps the snapshot or version it loaded first, PostgreSQL and Redshift are read in one
  snapshot, and Databricks at one table version. The
  CLI exits 2 on `changed`, also after the JSON is written, and on `unchecked` for an input
  that is read more than once (a local Parquet file); it names on stderr any other input it
  could not check. `diff()` does not raise: call `check_inputs()` after reading the result.
- Iceberg and Delta tables are read batch by batch into DuckDB, which spills to disk past
  `--memory-limit`, instead of whole into Arrow memory. Iceberg data files are read one at a
  time, each with its delete files applied. Each source is read once, so one snapshot or
  version is used from start to end. A remote Parquet input is also read once.
- Delta tables with deletion vectors or column mapping are read through delta-rs's query
  engine, which applies them. Before, deltalake refused to read them this way (seen with
  deltalake 1.7 on tables written by Spark). Type widening is still refused (exit 2).
- A changed `DATE` or `TIMESTAMP` before 1582-10-15 whose values are apart by exactly the
  Julian/Gregorian gap of that date carries a note, `possible Julian/Gregorian calendar shift`
  (`CellChange.note`, `"note"` in `--json`). It is still reported as changed.
- README: the comparison rules for `-0.0`, NaN, NULL, empty strings, mixed types, tolerance and
  nested columns.

- Web UI: a top navigation bar, a Grid page (one row per comparison, one column per day, hour or
  minute, each cell the latest run), a history strip per comparison on the run list and the run
  page, changed-column bars and old → new example rows on the run page, and light and dark
  themes.

### Added (preview, not a stable API yet)

- `lakesift.engine`: bucket-hash comparison engine for DuckDB sources and Postgres 14+ (read-only,
  snapshot per pass, recheck of in-flight rows). The `lake-sift` command uses it for
  `--engine bucket`; calling it from Python is what may still change.
  It follows the same comparison rules as `diff()` (`lakesift.rules`) and refuses, with an error,
  what it cannot decide by them: column pairs compared as text (text vs number, `BOOLEAN` vs
  `INTEGER`, `UUID` vs `VARCHAR`), key pairs of different kinds, `TIME`, `INTERVAL`, LIST, STRUCT
  and MAP columns, a Postgres decimal against a float, and a decimal without a declared scale
  against a float. It has no `--tolerance` or `--ignore-case`.
- `pip install 'lake-sift[postgres]'` extra (psycopg), for `lakesift.engine`.
