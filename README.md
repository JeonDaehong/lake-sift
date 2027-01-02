<p align="center">
  <picture>
    <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/banner-compact-dark.svg">
    <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/banner-compact-light.svg">
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/banner-dark.svg">
    <img alt="lake-sift: validate Parquet, Iceberg and Delta migrations in one command. See exactly which rows and cells differ. Two tables pass through a sieve; matching rows fade out and only the changed, removed and added rows remain." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/banner-light.svg" width="100%">
  </picture>
</p>

<p align="center">
  <a href="https://pypi.org/project/lake-sift/"><img alt="PyPI" src="https://img.shields.io/pypi/v/lake-sift.svg"></a>
  <a href="https://github.com/JeonDaehong/lake-sift/blob/main/LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache%202.0-blue.svg"></a>
  <a href="https://github.com/JeonDaehong/lake-sift/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/JeonDaehong/lake-sift/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/marketplace/actions/lake-sift-data-diff"><img alt="GitHub Marketplace" src="https://img.shields.io/badge/GitHub%20Marketplace-lake--sift-blue?logo=github"></a>
  <a href="https://www.python.org/"><img alt="Python 3.10+" src="https://img.shields.io/badge/python-3.10%2B-blue.svg"></a>
</p>

lake-sift compares two tables row by row and cell by cell. It reads Parquet, Iceberg, Delta and
PostgreSQL, in any mix, and reports the rows that exist on one side only and the cells that changed.
Use it to check a migration, a backfill or an export, or to stop a pull request that changes data. It
runs on one machine, without Spark or a warehouse.

<p align="center">
  <img alt="An animated terminal recording of lake-sift on a 1,000,000-row orders table, a Parquet export of the old system against the migrated Delta table. The first command shows 999,998 rows differing because the loader rewrote updated_at. The second, with -x updated_at and --show-values (the data is generated, so the recording prints values), reports 1 added row, 2 removed rows and 4 changed cells: one status from shipped to paid and three amounts off by one cent. The wall-clock time is printed under each command. With reduced motion the full transcript is shown." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/terminal-demo.svg" width="800">
</p>

A Parquet export against the migrated Delta table, 1,000,000 generated rows per side (recorded with
0.6.1).

## Installation

```bash
pip install lake-sift
```

Python 3.10 or newer. Parquet works out of the box. Other sources need an extra, for example
`pip install "lake-sift[iceberg,delta,postgres]"`.

## Quick start

```bash
# two small files: id 2 is removed, id 4 is added, id 3 changes
python -c "import pyarrow as pa, pyarrow.parquet as pq; pq.write_table(pa.table({'id':[1,2,3],'amount':[10.0,4.25,19.9]}),'a.parquet'); pq.write_table(pa.table({'id':[1,3,4],'amount':[10.0,21.9,12.0]}),'b.parquet')"

lake-sift a.parquet b.parquet --key id --show-values
```

```text
+1 added  -1 removed  ~1 changed rows (1 cells)
  top changed columns: amount (1)
- id=2, amount=4.25
+ id=4, amount=12.0
~ [id=3] amount: 19.9 → 21.9
```

Without `--show-values`, only keys, column names and counts are printed.

The exit code makes it a check for CI, also as a [GitHub Action](https://github.com/JeonDaehong/lake-sift/blob/main/docs/github-action.md):

| Code | Meaning |
|---|---|
| `0` | no differences |
| `1` | differences found |
| `2` | the comparison could not be made |

To compare many tables in one run, list them in a file: `lake-sift batch tables.ini`.
[More](https://github.com/JeonDaehong/lake-sift/blob/main/docs/batch.md)

## Sources

| Source | Example | Status |
|---|---|---|
| Parquet | `exports/*.parquet`, `s3://bucket/orders.parquet` | supported |
| Iceberg | `iceberg:prod/sales.orders@1042` (snapshot, branch or tag) | supported |
| Delta | `delta:/data/orders@12` (version) | supported |
| PostgreSQL 14+ | `postgres:sales.orders` | supported |
| Redshift | `redshift:sales.orders` | [tested by hand](https://github.com/JeonDaehong/lake-sift/blob/main/docs/sources.md#redshift-and-databricks) |
| Databricks | `databricks:main.sales.orders@12` | not yet verified |

Redshift was tested by hand on Redshift Serverless; no automatic test connects to it. Databricks was
written from the vendor's documentation and has never been run against the real service. See [Sources](https://github.com/JeonDaehong/lake-sift/blob/main/docs/sources.md#redshift-and-databricks) before you use them.

## How it works

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/architecture-dark.svg">
    <img alt="Architecture of lake-sift in layers. Ways in: CLI, Python API, web UI, GitHub Action. The Python layer holds the planner, input checks, explanations, reports, and the source adapters built on PyArrow, PyIceberg, delta-rs and psycopg. It talks in SQL and Arrow batches to three engines: DuckDB (C++) for the exact comparison, join by key and spill to disk; the Rust core for row fingerprints of files compared with a database; and SQL pushdown for row fingerprints computed inside the database. Results: terminal, JSON, Markdown, web page, and exit code 0 same, 1 different, 2 error. Data sources: Parquet, Iceberg, Delta, PostgreSQL, Redshift, and Databricks, which is not yet verified." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/architecture-light.svg" width="100%">
  </picture>
</p>

DuckDB joins the two sides by key and compares them exactly. When one side is a database, checksums
are computed inside it first, and only the rows of the blocks that differ are read. Each side is read
at one snapshot, version or transaction. [More](https://github.com/JeonDaehong/lake-sift/blob/main/docs/how-it-works.md)

## Performance

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/cards-dark.svg">
    <img alt="Measured on one desktop PC: 1.1 seconds to compare 1 million rows per side; Iceberg --preview in 96 ms reading 733 KB of a 23.9 MB table; 250 tests passed; 0 servers to run." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/cards-light.svg" width="100%">
  </picture>
</p>

Comparing two Parquet files of 1M rows takes about a second on a desktop PC, and 10M rows about 6.5
seconds and 1.9 GB of memory (measured with 0.6.1):

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/scaling-dark.svg">
    <img alt="Line charts of wall time and peak memory against rows per side: 100k rows 0.6 s and 96 MB, 1M rows 1.1 s and 253 MB, 3M rows 2.2 s and 618 MB, 10M rows 6.5 s and 1,924 MB. A bar splits the 10M-row run into imports 0.30 s, diff 3.54 s and printing 2.19 s." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/scaling-light.svg" width="860">
  </picture>
</p>

The next chart is the PostgreSQL baseline from before 0.7. Pulling both tables into DuckDB was
fastest, with no network in between. No later lake-sift has been measured on that setup.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/bench-dark.svg">
    <img alt="Bar chart. Comparing two 10-million-row PostgreSQL tables: reladiff 0.6.0 with 8 threads took 11.2 s when identical, 15.1 s with 20 differing keys and 44.9 s with 1% scattered differences; pulling both tables into DuckDB and joining was fastest at 2.3, 2.3 and 2.4 s, with the database and the client on the same machine so almost nothing crossed a network, and it held about 1,650 MB in memory. The new lake-sift engine is not measured yet. Peak client memory in the 1% case: reladiff 248 MB, DuckDB pull 1,668 MB, lake-sift 0.6.0 on a Parquet export of the same data 3,839 MB." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/bench-light.svg" width="860">
  </picture>
</p>

Setups, scripts and more results are in [Benchmarks](https://github.com/JeonDaehong/lake-sift/blob/main/docs/benchmarks.md).

## Web UI

`pip install "lake-sift[web]"`, then `lake-sift web`, starts a local page that runs comparisons and
keeps their history. It has no login. The screenshots show generated data.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-grid-dark.png">
    <img alt="The lake-sift web UI grid page: one row per comparison (customers, orders, payments, products, shipments, each a legacy Parquet export against a Delta table) and one column per nightly load. Cells are red where the load differed, grey where the comparison could not run, green where it matched; the latest shipments load is red again." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-grid-light.png" width="100%">
  </picture>
</p>
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-runs-dark.png">
    <img alt="The lake-sift web UI run list: totals of 25 runs, 16 identical, 8 with differences, 1 error, then one row per run with its status badge, the two sides, the key, the change counts, a history strip of that comparison and the time it took." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-runs-light.png" width="49%">
  </picture>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-run-dark.png">
    <img alt="A single run in the lake-sift web UI: legacy/orders.parquet against delta:lake/orders@0 differs, scope key order_id, exclude loaded_at. Tiles show 0 added, 1,204 removed, 37 rows and 37 cells changed. A bar shows all 37 changed cells are in the amount column, and example cards show each key with the old amount struck through and the new one, such as 113.06 to 113.05 (the demo server runs with --show-values)." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-run-light.png" width="49%">
  </picture>
</p>

## Limitations

- Every comparison needs a key.
- There is no connector for MySQL, Snowflake or other databases.
- Tables that change during the check show the new rows as differences. Pin a snapshot or version.

[All limitations, plans and other tools](https://github.com/JeonDaehong/lake-sift/blob/main/docs/limitations.md)

## Documentation

- [Command line](https://github.com/JeonDaehong/lake-sift/blob/main/docs/usage.md)
- [Many tables](https://github.com/JeonDaehong/lake-sift/blob/main/docs/batch.md)
- [Sources and credentials](https://github.com/JeonDaehong/lake-sift/blob/main/docs/sources.md)
- [Iceberg and Delta](https://github.com/JeonDaehong/lake-sift/blob/main/docs/iceberg-delta.md)
- [Comparison rules](https://github.com/JeonDaehong/lake-sift/blob/main/docs/comparison-rules.md)
- [How it works](https://github.com/JeonDaehong/lake-sift/blob/main/docs/how-it-works.md)
- [GitHub Action](https://github.com/JeonDaehong/lake-sift/blob/main/docs/github-action.md)
- [Python API](https://github.com/JeonDaehong/lake-sift/blob/main/docs/python-api.md)
- [Web UI](https://github.com/JeonDaehong/lake-sift/blob/main/docs/web-ui.md)
- [Benchmarks](https://github.com/JeonDaehong/lake-sift/blob/main/docs/benchmarks.md)
- [Limitations](https://github.com/JeonDaehong/lake-sift/blob/main/docs/limitations.md)
- [Changelog](https://github.com/JeonDaehong/lake-sift/blob/main/CHANGELOG.md)

## Contributing

Issues and pull requests are welcome. To run the tests:

```bash
pip install -e ".[dev]"
pytest
```

## License

[Apache License 2.0](https://github.com/JeonDaehong/lake-sift/blob/main/LICENSE)
