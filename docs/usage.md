# Command line

```bash
lake-sift LEFT RIGHT --key COLUMNS [options]
```

`LEFT` is the base ("before") and `RIGHT` the side compared with it ("after"). Each is a Parquet
path or one of the forms in [Sources](sources.md), in any mix.

```bash
lake-sift a.parquet b.parquet -k id
lake-sift a.parquet b.parquet -k order_id,line_no -x updated_at --json
lake-sift export.parquet "delta:/data/orders@12" -k order_id
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id
```

## Installation

Python 3.10 or newer. Parquet needs no extra; the others are optional:

| Extra | Adds |
|---|---|
| `lake-sift[iceberg]` | Iceberg tables (PyIceberg) |
| `lake-sift[delta]` | Delta tables (delta-rs) |
| `lake-sift[postgres]` | PostgreSQL (psycopg) |
| `lake-sift[redshift]` | Redshift, [not yet verified](sources.md#redshift-and-databricks) |
| `lake-sift[databricks]` | Databricks, [not yet verified](sources.md#redshift-and-databricks) |
| `lake-sift[sql]` | predicting a query's output schema (SQLGlot) |
| `lake-sift[web]` | the [web UI](web-ui.md) |

The wheels for Linux (x86_64 and aarch64, glibc 2.28 or newer), macOS (arm64 and x86_64) and
Windows (x86_64) contain the compiled [Rust core](how-it-works.md#rust-core). Elsewhere, for
example on Alpine Linux, `pip` installs the pure Python package. It needs no compiler and gives
the same answers.

From source, the Rust core is built only when asked for, and needs a Rust toolchain:

```bash
git clone https://github.com/JeonDaehong/lake-sift.git
cd lake-sift
pip install -e ".[dev]"                          # pure Python
LAKESIFT_BUILD_RUST=1 pip install -e ".[dev]"    # with the Rust core
```

## Options

| Option | Meaning |
|---|---|
| `--key`, `-k` | Columns that identify a row, comma-separated. Required except with `--schema-only` and `--preview`. |
| `--columns`, `-c` | Compare only these columns. |
| `--exclude`, `-x` | Leave these columns out. `*`, `?` and `[...]` are patterns. |
| `--tolerance`, `-t` | Numbers are equal when they differ by at most this much. |
| `--ignore-case`, `-i` | Compare text without case. |
| `--allow-duplicates` | Accept repeated keys and compare their rows as a multiset. |
| `--rename`, `--json-columns`, `--latest-by`, `--deleted-flag`, `--changed-after` | For [copies that are stored differently](comparison-rules.md#comparing-a-copy). |
| `--allow-unverified-masking` | Compare as a Redshift user who cannot see masking policies, [on your word](sources.md#a-redshift-user-who-cannot-see-masking-policies) that nothing is masked. Every report says it was not verified. |
| `--schema-only` | Compare the [schemas only](#schema-only). |
| `--structural-only` | With `--schema-only`, ignore type changes. |
| `--upstream`, `-u`, `--sql-dialect` | Input tables and dialect of a [`sql:` operand](#predicting-a-querys-schema). |
| `--preview` | Bound the diff from [Iceberg metadata](iceberg-delta.md#preview) without reading data. |
| `--json`, `--markdown`, `--summary` | Output format. The default is text for a terminal. |
| `--show-values` | Print cell values. They are [masked](#masked-values) by default. |
| `--sample`, `-n` | Rows to print per kind of change. |
| `--top` | Columns to list by number of changed cells (default 5, 0 for none). |
| `--no-explain` | Leave out the [possible explanations](comparison-rules.md#possible-explanations). |
| `--memory-limit` | Memory for the engine, 2GB by default. See [Memory](how-it-works.md#memory). |
| `--engine` | `auto`, `sql` or `bucket`. See [Engines](how-it-works.md#engines). |

Only the key and the compared columns are read. With `--columns` or `--exclude`, added and removed
rows therefore show only those columns. Schema changes are still found over all columns. A name in
`--columns` that neither side has is an error, so that a typo cannot turn a check into a no-op.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | No differences |
| `1` | Differences found |
| `2` | The comparison could not be made: missing column, `NULL` or duplicate key, unreadable input, input changed while it was read |

`--schema-only` uses the same codes. With `--preview`, `0` means provably identical and `1` means
the sides may differ.

## Masked values

Reports show keys, column names and counts. Every other value is printed as `***`; a `NULL` stays
`None`. `--show-values` prints the values. Keep it out of CI logs.

Keys are always printed. If a key is personal data, such as an e-mail address, compare on a
surrogate key or do not publish the report.

lake-sift's own error messages contain no cell values. Errors from DuckDB, Arrow or a table library
can quote the value that failed, so single-quoted text in them is masked. A value printed without
quotes is not caught.

## Schema only

`--schema-only` compares column names and types. It needs no key and reads no rows: Iceberg and
Delta report the schema from metadata, Parquet from the footer.

```bash
lake-sift "iceberg:prod/sales.orders@main" "delta:/build/sales.orders" --schema-only
# ~ column amount: INTEGER → DOUBLE
# - column discount (DOUBLE)
```

### Predicting a query's schema

A `sql:` operand is a file with a query. [SQLGlot](https://github.com/tobymao/sqlglot) infers the
columns the query would return from the schemas of its input tables, without running it. This finds
a dropped or renamed column before the pipeline runs. Name each input table with `--upstream`:

```bash
lake-sift "iceberg:prod/sales.orders" sql:model.sql --schema-only \
  -u orders="iceberg:prod/sales.orders" -u customers=customers.parquet
```

Which columns exist is predicted reliably. Types are a best effort; `--structural-only` ignores
them. `sql:` works only with `--schema-only` and needs the `sql` extra.
