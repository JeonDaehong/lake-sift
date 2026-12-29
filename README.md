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

**Validate Parquet, Iceberg and Delta migrations in one command, not a pile of
hand-written queries. See exactly which rows and cells differ.**

`lake-sift` compares two datasets row by row and cell by cell, on one machine, with no
Spark, no warehouse and no framework. Today it reads **Parquet files, Iceberg snapshots
and Delta versions**, in any mix, and **PostgreSQL tables** *(main only)*. Redshift and
Databricks tables can be read too *(main only)*, but that part is written from the vendors'
documentation and [not yet verified against the real services](#redshift-and-databricks-tables).
It prints the rows that exist on one side only, and for rows that exist on both, every cell
that changed with its old and new value. The exit code (`0` same, `1` differs, `2` could not
compare) makes it a CI gate.

> **This README follows `main`.** The latest release on PyPI is 0.6.0. Parts marked
> *(main only)* and everything in the [unreleased section of the CHANGELOG](https://github.com/JeonDaehong/lake-sift/blob/main/CHANGELOG.md)
> are not in it yet, and the numbers and screens on this page were made with `main`.
> To try them now: `pip install "lake-sift[web] @ git+https://github.com/JeonDaehong/lake-sift.git@main"`

<a id="architecture"></a>
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/architecture-dark.svg">
    <img alt="Architecture of lake-sift in layers. Ways in: CLI, Python API, web UI, GitHub Action. The Python layer holds the planner, input checks, explanations, reports, and the source adapters built on PyArrow, PyIceberg, delta-rs and psycopg. It talks in SQL and Arrow batches to three engines: DuckDB (C++) for the exact comparison, join by key and spill to disk; the Rust core for row fingerprints of files compared with a database; and SQL pushdown for row fingerprints computed inside the database. Results: terminal, JSON, Markdown, web page, and exit code 0 same, 1 different, 2 error. Data sources: Parquet, Iceberg, Delta, PostgreSQL, and Redshift and Databricks, which are not yet verified." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/architecture-light.svg" width="100%">
  </picture>
</p>
<p align="center"><sub>
  What <code>main</code> is made of, step by step in <a href="#how-it-works">How it works</a>.
  Two files are compared in DuckDB alone; the Rust core is used against a database.
</sub></p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/cards-dark.svg">
    <img alt="Measured on one desktop PC: 1.1 seconds to compare 1 million rows per side; Iceberg --preview in 96 ms reading 733 KB of a 23.9 MB table; 250 tests passed; 0 servers to run." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/cards-light.svg" width="100%">
  </picture>
</p>
<p align="center"><sub>
  Measured on one desktop PC, no network: AMD Ryzen 5 5600X 6-Core Processor (12 threads), 32 GB RAM, NVMe SSD, Windows 11, Python 3.10.11, DuckDB 1.5.6, PyArrow 25.0.1, lake-sift 0.6.1 at commit <code>677f9d6</code>, 2026-12-22. <b>1M rows</b>: two Parquet files, 5 columns, 0.1% of rows changed, median of 3 runs of the whole <code>lake-sift a.parquet b.parquet -k order_id</code> process, start-up included. <b>--preview</b>: a 5,000,000-row Iceberg table (local SQLite catalog, 10 appends), previewing the last append of 500,000 rows; bytes the process read from disk while the command ran, after imports. <b>Tests</b>: the full <code>pytest</code> suite at commit <code>7dd031f</code>, 250 passed, 0 failed. Reproduce: <a href="https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/measure_local.py"><code>measure_local.py</code></a>. Slower and memory-hungry cases are in <a href="#benchmarks">Benchmarks</a>.
</sub></p>

<p align="center">
  <img alt="An animated terminal recording of lake-sift on a 1,000,000-row orders table, a Parquet export of the old system against the migrated Delta table. The first command shows 999,998 rows differing because the loader rewrote updated_at. The second, with -x updated_at and --show-values (the data is generated, so the recording prints values), reports 1 added row, 2 removed rows and 4 changed cells: one status from shipped to paid and three amounts off by one cent. The wall-clock time is printed under each command. With reduced motion the full transcript is shown." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/terminal-demo.svg" width="800">
</p>
<p align="center"><sub>
  Played back from a real run, at real speed (only the typing is simulated):
  <a href="https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/record_terminal.py"><code>record_terminal.py</code></a>
  builds the two tables, runs the commands in a pseudo-terminal and records when each line arrived
  (<a href="https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/terminal-demo.txt">plain transcript</a>). 1,000,000 rows per side on a Windows PC.
  The data is generated, so the second command passes <code>--show-values</code>; without it
  lake-sift prints keys, column names and counts, and masks every other value as <code>***</code>.
</sub></p>

### Every run, kept and browsable

`pip install "lake-sift[web]"` and `lake-sift web` give you a local page that keeps every
comparison: start one from a form, see each table's history as a colour strip, and open a
run to see which columns changed and example rows by key. Values other than the key are
hidden unless the server is started with `lake-sift web --show-values` *(main only)*.
*(main only: the grid, the history strips, this run page and the theme switch are not in
0.6.0 on PyPI yet; install from git as shown above to use them.)*

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-grid-dark.png">
    <img alt="The lake-sift web UI grid page: one row per comparison (customers, orders, payments, products, shipments, each a legacy Parquet export against a Delta table) and one column per nightly load. Cells are red where the load differed, grey where the comparison could not run, green where it matched; the latest shipments load is red again." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-grid-light.png" width="100%">
  </picture>
</p>

<details open>
<summary>Run list and a single run</summary>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-runs-dark.png">
    <img alt="The lake-sift web UI run list: totals of 25 runs, 16 identical, 8 with differences, 1 error, then one row per run with its status badge, the two sides, the key, the change counts, a history strip of that comparison and the time it took." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-runs-light.png" width="100%">
  </picture>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-run-dark.png">
    <img alt="A single run in the lake-sift web UI: legacy/orders.parquet against delta:lake/orders@0 differs, scope key order_id, exclude loaded_at. Tiles show 0 added, 1,204 removed, 37 rows and 37 cells changed. A bar shows all 37 changed cells are in the amount column, and example cards show each key with the old amount struck through and the new one, such as 113.06 to 113.05 (the demo server runs with --show-values)." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/web-run-light.png" width="100%">
  </picture>
</p>

</details>

<p align="center"><sub>
  Screenshots of the real web UI on demo data: a made-up shop migration with five tables
  and five nightly loads, built and captured by
  <a href="https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/make_web_demo.py"><code>make_web_demo.py</code></a>.
  The data is made up, so the demo server runs with <code>--show-values</code>; a default server
  shows <code>***</code> in place of the old and new values.
  The theme button switches light and dark; these follow your GitHub theme.
</sub></p>

**Contents** ·
[Web UI](#every-run-kept-and-browsable) ·
[Try it in 30 seconds](#try-it-in-30-seconds) ·
[How it works](#how-it-works) ·
[How it compares](#how-it-compares) ·
[Benchmarks](#benchmarks) ·
[What it is bad at](#what-it-is-bad-at) ·
[Roadmap](#roadmap) ·
[Features](#features) ·
[Usage](#usage) ·
[GitHub Action](#github-action)

## Try it in 30 seconds

```bash
pip install lake-sift

# two tiny Parquet files: id 2 is removed, id 4 is added, id 3 changes
python -c "import pyarrow as pa, pyarrow.parquet as pq; pq.write_table(pa.table({'id':[1,2,3],'amount':[10.0,4.25,19.9]}),'a.parquet'); pq.write_table(pa.table({'id':[1,3,4],'amount':[10.0,21.9,12.0]}),'b.parquet')"

lake-sift a.parquet b.parquet --key id
```

```console
+1 added  -1 removed  ~1 changed rows (1 cells)
  top changed columns: amount (1)
- id=2
+ id=4
~ [id=3] amount: *** → ***
  values hidden; pass --show-values to print them
```

The exit code is `1` because the files differ. Only keys, column names and counts are
printed by default *(main only; 0.6.0 prints values)*; add `--show-values` to see them:

```console
$ lake-sift a.parquet b.parquet --key id --show-values
...
- id=2, amount=4.25
+ id=4, amount=12.0
~ [id=3] amount: 19.9 → 21.9
```

> **Keys are printed.** The key identifies each row in every report, masked or not. If the
> key is itself personal data (an e-mail address, an account number), diff on a surrogate
> key, or keep the report where the data already is: do not post it to a PR or a shared log.

Point it at your own data next:

```bash
lake-sift export.parquet "delta:/data/orders@12" -k order_id -x updated_at   # Parquet vs a Delta version
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id   # two snapshots
```

Iceberg and Delta need an extra: `pip install "lake-sift[iceberg]"` or `"lake-sift[delta]"`
([all extras](#installation)). To gate a pull request, use the
[GitHub Action](#github-action).

## How it works

Python plans the work, reads the sources and writes the report; the engines in the
[picture above](#architecture) do the heavy part. One comparison takes four steps:

1. **Pin and check the inputs**: one snapshot, version or transaction per side.
2. **Find the buckets of rows that differ** by their fingerprints, when a side is a database.
   The database computes its own; the file side is computed by the optional
   [Rust core](#rust-core-main-only), or by DuckDB SQL without it. **With files on both sides the
   default skips this step**; `--engine bucket` turns it on, in DuckDB SQL.
3. **Compare exactly** in DuckDB: the rows of the differing buckets, or every row when step 2
   was skipped or more than 30% of the buckets differ.
4. **Explain**: name possible causes, which still count as differences.

What that means for you:

- **Read less.** Only the key and the columns you compare are read; `--exclude` drops
  columns that always differ (load timestamps, audit columns).
- **Compare in SQL.** The comparison is DuckDB SQL. `NULL` equals `NULL` in value
  columns, a `NULL` or duplicate key is an error instead of a silent mismatch, and
  timestamps are compared in UTC whatever the machine's time zone *(main only: the `NULL`
  key error and the UTC rule)*.
- **Answer at the cell.** A changed row is reported as `~ [key] column: old → new`, not
  just "row hash differs".

## How it compares

What each tool does today, from its own docs and issues (checked December 2026).

| | Compares | Parquet / Iceberg / Delta, row by row | Databases | Many tables per run | Runs on | License |
|---|---|---|---|---|---|---|
| **lake-sift** | files, lakehouse snapshots and PostgreSQL tables, mixed | **Yes** | PostgreSQL *(main only)*; Redshift and Databricks *(main only)*, [not yet verified](#redshift-and-databricks-tables) | No ([Roadmap](#roadmap)) | one machine (DuckDB) | Apache-2.0 |
| [reladiff](https://github.com/erezsh/reladiff) | two database tables | No (only through a DuckDB view, unverified) | Yes | No | one machine, hashing in the DB | MIT |
| [data-validation-tool](https://github.com/GoogleCloudPlatform/professional-services-data-validator) | databases via Ibis | No row validation on file sources; no Iceberg/Delta | Yes | Yes | one machine | Apache-2.0 |
| [Lakebridge Reconcile](https://github.com/databrickslabs/lakebridge) | a source against Databricks | Only Delta, as the Databricks target | Yes, target must be Databricks | Yes | Databricks | Databricks License |
| [datacompy](https://github.com/capitalone/datacompy) | dataframes you already loaded | You load them | You load them | No | Pandas / Polars / Spark | Apache-2.0 |
| [SQLMesh `table_diff`](https://sqlmesh.readthedocs.io/en/stable/guides/tablediff/) | two tables in one engine | Only what that engine can query | Yes, one engine (cross-engine is paid Tobiko Cloud) | Yes, by model | SQLMesh project | Apache-2.0 |

Pick lake-sift when at least one side is a file or a lakehouse table and you want the exact
rows and cells. When both sides live in databases, a database tool covers more of them today.

<details>
<summary>Why lake-sift stays small</summary>

Most data-diff tools are bound to something heavier — a warehouse, a transform
framework, a JVM cluster, or a catalog. `lake-sift` deliberately stays small and
unbound:

| Existing tool | Bound to |
|---|---|
| Datafold / Recce | a warehouse + dbt workflow |
| SQLMesh `table_diff` | the SQLMesh framework |
| lakeFS `refs_data_diff` | lakeFS + Spark + a JAR |
| Iceberg changelog / Delta CDF | Spark/JVM, change tracking enabled up front |
| reladiff | DB connections (not files/snapshots) |

**lake-sift's niche:** engine-neutral · single-node · framework-free ·
format-native · review-oriented output.

Being format-native also buys speed rather than costing it: `--preview` bounds a diff from
Iceberg's own manifests in milliseconds, reading no data — no Spark, and no change
tracking that had to be enabled before the change you want to inspect.

</details>

## Benchmarks

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/bench-dark.svg">
    <img alt="Bar chart. Comparing two 10-million-row PostgreSQL tables: reladiff 0.6.0 with 8 threads took 11.2 s when identical, 15.1 s with 20 differing keys and 44.9 s with 1% scattered differences; pulling both tables into DuckDB and joining was fastest at 2.3, 2.3 and 2.4 s, with the database and the client on the same machine so almost nothing crossed a network, and it held about 1,650 MB in memory. The new lake-sift engine is not measured yet. Peak client memory in the 1% case: reladiff 248 MB, DuckDB pull 1,668 MB, lake-sift 0.6.0 on a Parquet export of the same data 3,839 MB." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/bench-light.svg" width="860">
  </picture>
</p>

This is the baseline the next engine has to beat. **lake-sift does not read PostgreSQL
yet**, so its new engine has an empty slot until it is measured on the same setup.

> **The fastest column is "pull everything + DuckDB join", and that is not hidden here.**
> It ran with PostgreSQL and the client on the same machine over a unix socket, so moving
> all 20,000,000 rows cost almost no network time, and it held **1,649–1,668 MB** of memory
> doing so. Across a real network the same pull has to move about 2.26 GB, roughly 18 s at
> 1 Gbps (calculated, not measured).

| 10M rows per side (time · peak client memory) | reladiff 0.6.0, 8 threads | Pull all + DuckDB join (same host, no network) | lake-sift 0.6.0 | lake-sift new engine |
|---|---:|---:|---:|---:|
| Identical | 11.2 s · 32 MB | **2.3 s** · 1,649 MB | n/a (no PostgreSQL) | not measured yet |
| 20 keys differ | 15.1 s · 55 MB | **2.3 s** · 1,650 MB | n/a | not measured yet |
| 1% differ, scattered | 44.9 s · 248 MB | **2.4 s** · 1,668 MB | 5.5 s · **3,839 MB** on a Parquet export | not measured yet |
| Rows sent to the client, identical case | 208 | all 20,000,000 | n/a | not measured yet |
<!-- new-engine: fill the last column from bench results with tool = "lake-sift-engine", then re-run docs/assets/scripts/make_charts.py -->

- **Setup.** PostgreSQL 16 with both tables on one AWS EC2 `m7i.2xlarge` (8 vCPU, 32 GB,
  Ubuntu 24.04), client on the same host over a unix socket, so there is **no network
  cost**. 7 columns (`bigint` key, text, float, numeric, timestamptz, text, int with 10%
  NULL), about 1.37 GB per table. Measured 2026-12-22, one run each.
- **What it says.** On one host, pulling everything and joining is fastest but costs
  memory and moves every row; across a real network that changes (about 18 s per 1 Gbps
  just to move 2.26 GB, calculated, not measured). reladiff moves almost nothing when
  tables match but re-scans them at every step, and downloads everything when differences
  are scattered.
- **Where lake-sift loses today.** 3.8 GB peak memory for 10M rows of Parquet. In 0.6,
  Iceberg/Delta tables are loaded whole into memory (on main they are streamed, see
  [Large Iceberg and Delta tables](#large-iceberg-and-delta-tables-main-only)). See
  [What it is bad at](#what-it-is-bad-at).
- **Correctness probes** on the same setup: reladiff reported 4 known-different cases as
  equal (key separator collision, `NULL` vs the text `'<null>'`, `DECIMAL` scale, timestamp
  precision), rounded away a 5.5e-17 float difference by design, and failed with an error
  on 2 (`NULL` vs `''`, text keys). With the server in a
  non-UTC zone and 8 threads it reported 166,025 false differences on identical tables
  ([reladiff#96](https://github.com/erezsh/reladiff/issues/96)). The plain DuckDB join got
  every case right except a duplicated key, which a join hides.
- **Reproduce.** Scripts and raw results:
  [`bench/reladiff_baseline/`](https://github.com/JeonDaehong/lake-sift/tree/main/bench/reladiff_baseline).
  Every number and condition: [`bench/reladiff_baseline/README.md`](https://github.com/JeonDaehong/lake-sift/blob/main/bench/reladiff_baseline/README.md).
  Chart: [`make_charts.py`](https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/make_charts.py).

### How lake-sift grows with rows, on one PC

These are the numbers behind the cards at the top, measured on one desktop PC with no
network in the way.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/scaling-dark.svg">
    <img alt="Line charts of wall time and peak memory against rows per side: 100k rows 0.6 s and 96 MB, 1M rows 1.1 s and 253 MB, 3M rows 2.2 s and 618 MB, 10M rows 6.5 s and 1,924 MB. A bar splits the 10M-row run into imports 0.30 s, diff 3.54 s and printing 2.19 s." src="https://raw.githubusercontent.com/JeonDaehong/lake-sift/main/docs/assets/scaling-light.svg" width="860">
  </picture>
</p>

| Rows per side (Parquet vs Parquet, 0.1% changed) | Wall time, whole CLI run | Peak memory | What to notice |
|---|---:|---:|---|
| 100,000 | 0.62 s | 96 MB | mostly start-up: Python, DuckDB and the imports |
| 1,000,000 | 1.15 s | 253 MB | the 1M card |
| 3,000,000 | 2.17 s | 618 MB | 3× the rows, 1.9× the time |
| 10,000,000 | 6.50 s | 1,924 MB | memory grows with rows: about 202 bytes per row per side at this size |
| 1,000,000, Parquet vs **Delta** | 1.27 s | 313 MB | the Delta side is read through delta-rs into Arrow |

- **Setup.** AMD Ryzen 5 5600X 6-Core Processor (12 threads), 32 GB RAM, NVMe SSD, Windows 11, Python 3.10.11, DuckDB 1.5.6, PyArrow 25.0.1, lake-sift 0.6.1 at commit `677f9d6`, 2026-12-22. Two generated tables per size (`order_id`, `customer_id`, `status`, `amount`, `created_at`), 0.1% of `amount` values changed. Each number is the median of 3 fresh processes of the CLI; peak memory is the process's peak working set. The 10M-row split runs the same diff through the Python API: imports 0.30 s, `diff()` with counts 3.54 s, fetching and printing the changed rows 2.19 s.
- **Reproduce.** [`measure_local.py`](https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/measure_local.py) writes every number to
  [`local-measurements.json`](https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/data/local-measurements.json);
  [`make_cards.py`](https://github.com/JeonDaehong/lake-sift/blob/main/docs/assets/scripts/make_cards.py) draws the cards and this chart from that file only.

### Large Iceberg and Delta tables *(main only)*

0.6 reads an Iceberg or Delta table whole into Arrow memory before comparing. Main reads it in
batches into DuckDB, which spills to disk past `--memory-limit`: Iceberg one data file at a
time with its delete files applied, Delta through delta-rs. Plain Iceberg files are not copied
at all ([below](#iceberg-files-read-by-duckdb-main-only)). Peak memory then follows the limit
instead of the table; the price is time.

| 20M rows per side, 6 columns (peak memory · time) | 0.6 way, limit 2 GB | main, limit 2 GB | 0.6 way, limit 500 MB | main, limit 500 MB |
|---|---|---|---|---|
| Iceberg v2, same snapshot (files read by DuckDB) | 5,631 MB · 2.3 s | 2,229 MB · 2.7 s | 4,205 MB · 4.0 s | 733 MB · 4.4 s |
| Iceberg v2, 1% deleted (position delete files) | 6,528 MB · 4.5 s | 2,900 MB · 6.2 s | 5,179 MB · 6.1 s | 1,466 MB · 8.1 s |
| Iceberg v3, 1% deleted (deletion vectors) | 6,614 MB · 4.5 s | 2,830 MB · 6.3 s | 5,136 MB · 6.2 s | 1,382 MB · 8.1 s |
| Delta, same version | 5,027 MB · 2.4 s | 3,385 MB · 4.0 s | 3,592 MB · 4.1 s | 1,586 MB · 5.2 s |
| Delta, 1% deleted (files rewritten) | 4,913 MB · 2.4 s | 3,324 MB · 4.0 s | 3,445 MB · 4.0 s | 1,540 MB · 5.1 s |
| Delta, 1% deleted (deletion vectors) | error (exit 2) | 3,076 MB · 4.6 s | error (exit 2) | 1,281 MB · 6.0 s |

- **Setup.** AWS EC2 `m7i.4xlarge` (16 vCPU, 64 GB), Ubuntu 24.04, Python 3.11, DuckDB 2.0.1,
  PyArrow 27.0.0, PyIceberg 0.12.0, deltalake 1.7.0, 2026-12-28. Tables written by Spark 3.5
  (Iceberg 1.9.2, Delta 3.3.2), generated: `id` BIGINT key, INT, DOUBLE, VARCHAR,
  DECIMAL(10,2), VARCHAR; 8 data files. The left side is the table before the delete, the
  right side the same snapshot or the one after it. The Iceberg rows were measured again on
  2026-12-29 with new data of the same shape. `diff()` with counts, median of 3 fresh
  processes; peak memory is the process's maximum resident set size. "0.6 way" is the code
  before this change, at commit `92a8658`.
- **What it says.** Memory above the limit is at most about 1.4 GB of Python, Arrow and library
  overhead. The extra time is the copy into DuckDB and reading files one at a time. In the rows
  with deletes, only the right side is copied.

### Iceberg files read by DuckDB *(main only)*

PyIceberg lists the snapshot's files. If they need nothing more from it, DuckDB reads them itself,
as it reads any Parquet file: no copy of the table is made, and each query reads only the columns
it needs. This takes all of:

- the table and its data files are on a local disk, in Parquet, without delete files;
- every file has exactly the columns of the snapshot being read: the same field ids, names and
  types in the same order (each file's footer is checked);
- the columns are boolean, int, long, float, double, decimal, date, timestamp, timestamptz, string
  or binary, and no `row_filter` is given.

Any other table is read through PyIceberg: one with renamed, added or widened columns that some
file does not have yet, files matched by a name mapping, `s3://` storage, delete files, nested
columns. The result is the same (tests compare the two ways on random tables), and the JSON says
which way each side was read: `"engine": {"read": {"left": {"reader": "duckdb", "data_files": 4},
"right": {"reader": "pyiceberg", "reason": "the table has delete files"}}}`.

| Tables (per side), 2 GB limit, DuckDB 1.5.6 | Through PyIceberg | Read by DuckDB |
|---|---|---|
| 10M rows × 6 columns, 4 files | 1.6 s · 3.2 GB | 1.1 s · 1.6 GB |
| 10M rows × 6 columns, 200 files | 3.3 s · 2.6 GB | 1.7 s · 1.5 GB |
| 5M rows × 24 columns, 4 files | 2.7 s · 4.1 GB | 1.5 s · 2.2 GB |
| 20M rows, 128-character text, 8 files | 6.8 s · 4.2 GB | 3.7 s · 2.8 GB |
| 1M rows in 1,000 files | 4.3 s · 0.4 GB | 1.7 s · 0.4 GB |

(`m7i.4xlarge`, 16 vCPU, local disk, generated data, SQL engine, faster of 2 runs, 2026-12-29.) With a memory limit far
below the table's size it can be slower on DuckDB 2.0: the text table at `--memory-limit 300MB` takes 44 s
instead of 25 s on 2.0.1, with 0.7 GB instead of 1.6 GB of memory. On 1.5.6 it takes 24 s instead
of 37 s.

## What it is bad at

Use something else, or wait for the [Roadmap](#roadmap), when:

- **Either side is a database other than PostgreSQL.** lake-sift reads PostgreSQL tables
  *(main only)*. Its Redshift and Databricks sources *(main only)* have **not been verified against
  the real services yet**. There is no MySQL or Snowflake connector; export those to Parquet
  first.
- **Tables are very large.** In 0.6 the selected columns of an Iceberg or Delta table are
  loaded whole into memory through Arrow, and hundreds of millions of rows will run out of
  memory. On main *(main only)* they are read in batches into DuckDB, which spills to disk
  past `--memory-limit`; at the same limit the run takes about 1.1 to 1.7 times as long
  ([measured](#large-iceberg-and-delta-tables-main-only)). Parquet is scanned lazily (on DuckDB 1.5
  only on main *(main only)*, where a glob of 1,000 files of 1,000 rows takes 1.4 to 4 times as
  long as before: 0.5 s on 1.5.6, 1.6 s on 1.5.0), but memory still grows with rows: 1.9 GB peak for 10M rows × 5 columns on the PC above, and
  3.8 GB for 10M rows × 7 columns in the PostgreSQL-export benchmark.
- **You need to check a whole schema.** One command compares one pair of tables. There is
  no table list, automatic pairing, key guessing or "rerun only the failures" yet.
- **The data is still changing.** Pin immutable versions (a file, an Iceberg snapshot id,
  a Delta version). A moving branch such as `@main` shows rows written in between as
  differences; there is no re-check of in-flight rows yet.
- **There is no usable key.** A key is required, a `NULL` key is an error, and duplicate
  keys need `--allow-duplicates` (multiset comparison, no cell-level pairing; both
  *main only*).
- **You want `--preview` on Delta.** The metadata-only preview is Iceberg only.
- **You want monitoring, scheduling or data-quality rules.** lake-sift only diffs. Call it
  from Airflow, Dagster or CI.

## Roadmap

> **Not available yet.** Everything below is planned work, not a feature of any released
> version.

Next (planned for 0.7):

- **More PostgreSQL types.** `numeric` without a declared precision and scale, `interval`,
  arrays, enums and, without `--json-columns`, `json`/`jsonb` are refused today (see [PostgreSQL tables](#postgresql-tables)).
- **Migration runs**: a schema or a list of tables in one command, automatic table and
  column pairing, key guessing that is verified before use, cheap checks first (schema,
  row count, aggregates) then row level, concurrency and cost limits, rerun only the
  failures, and one status report: same / different / could not check.
- **Data that changes during the check**: pin a point in time where the engine allows it,
  and re-check reported rows so rows still being replicated are labelled as in flight
  instead of as differences.

Later:

- **Redshift and Databricks, verified.** The sources exist on `main`, but no test has run
  against the real services. They will be called supported only after the tests pass against
  real accounts.
- Metadata skipping for Delta, and the Rust core for files on both sides where measurements show
  it pays off.

## Features

- **Schema diff** — added / removed columns, type changes.
- **Row diff** — keys present only on one side (added / removed).
- **Cell diff** — for shared keys, per-column `old → new` changes.
- **Single & composite keys**, with duplicate-key detection. With `--allow-duplicates` *(main only)*, rows of a repeated key are compared as a multiset (a surplus row is reported as removed/added; such rows carry only the key and compared columns, and have no cell-level pairing).
- **`NULL == NULL` treated as equal** in compared columns (unlike default SQL semantics). A NULL in a *key* column is an error (exit 2): it cannot identify a row *(main only)*.
- **Exact comparison across types** *(main only)* — `BIGINT` vs `DOUBLE`, `DECIMAL` vs `DOUBLE` and the like are compared without rounding; see [Comparison rules](#comparison-rules).
- **Time-zone independent** *(main only)* — comparisons run with the session zone pinned to UTC, so a naive `TIMESTAMP` is read as UTC and `TIMESTAMPTZ` values are reported in UTC, whatever the host's zone.
- **Column scoping** — `--columns` (only these) / `--exclude` (skip these, e.g. `updated_at`).
- **Schema-only mode** — `--schema-only` compares just the schemas (no key, no data read) as a pre-execution / contract gate.
- **Predicted-schema diff** — `SqlSchemaSource` infers a SQL query's output schema (via SQLGlot) to gate a change *before it runs*.
- **Diff preview** — `--preview` bounds a diff from Iceberg metadata alone (no data read): what it would cost, which partitions can differ, and a *proof* that a change touched no existing row.
- **Job auditing** — `audit(table, key=[...])` wraps a Python job and diffs the Iceberg table before vs after, isolating exactly what the job did (`@^` does the same for jobs you don't control).
- **Output modes** — human-readable color, machine-readable JSON, a Markdown report (for PR comments / CI step summaries), or summary-only. Cell values in the report are masked in all of them unless you pass `--show-values` *(main only)*.
- **CI-friendly exit codes** — `0` equal, `1` differences, `2` error.
- **Web UI** — `lake-sift web` serves a local run-history page: trigger a diff from a form, browse past runs with status badges, and inspect a run. On `main` only: per-comparison history strips, a colour grid of every comparison over time, a run page with changed columns and old → new example rows, and light and dark themes. Optional (`pip install "lake-sift[web]"`).
- **Single-node engine** — heavy comparison runs as DuckDB SQL; Python is a thin orchestrator.

## Common workflows

The real situations teams reach for `lake-sift`. Each is a short recipe — the
[Usage](#usage) section below has the full flag reference and the Python API.

### 1. Review a data-pipeline change the way you review code

<details>
<summary>Show the recipe</summary>

You changed a SQL model in a PR. You want to see *how the output moves* — not
whether the source data happened to drift overnight. Pin **one immutable input**,
run the old and the new model against it, and diff the two outputs, so every
difference is attributable to your change and nothing else:

```bash
python examples/deployment-gate/run_gate.py \
  --input orders=./_pinned/orders.parquet \
  --old model_old.sql --new model_new.sql --key order_id
# +12 added  -0 removed  ~1043 changed rows (1043 cells)   ← caused by your model change alone
```

Try it with zero setup: `python examples/deployment-gate/run_gate.py --demo`.
Full write-up in [`examples/deployment-gate/`](https://github.com/JeonDaehong/lake-sift/tree/main/examples/deployment-gate).

</details>

### 2. Block a breaking schema change *before* the pipeline runs

<details>
<summary>Show the recipe</summary>

A PR renames or drops a column a downstream table depends on. Catch it
statically — no data read, no pipeline run — by diffing the schema the new query
*would* produce against the live table:

```bash
lake-sift "iceberg:prod/sales.orders" "sql:model.sql" --schema-only \
  -u orders="iceberg:prod/sales.orders"
# - column discount (DOUBLE)     ← the downstream contract would break; exit 1 fails the check
```

</details>

### 3. Know a diff's blast radius *before* you run it

<details>
<summary>Show the recipe</summary>

Diffing a billion-row table is expensive, and most of the time the answer is "almost
nothing changed". Ask the table's own metadata first — `--preview` reads manifests only,
never data, and answers in milliseconds:

```bash
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id --preview
# blast radius (from metadata only, no data read)
#   files            2 of 822 differ  410 shared → provably identical
#   rows to scan     12,480 of 2,400,012,480  0.0% of a full diff
#   bytes to scan    8.4 MB of 91.2 GB
#   partitions       1 touched  by dt
# proof (from key ranges)
#   provably added   12,480 rows
#   provably removed 0 rows
#   may have changed at most 0 rows  pure append/delete: no existing row is touched
```

The last line is a *proof*, not an estimate: nothing existing was modified. Details in
[Metadata-only diff preview](#metadata-only-diff-preview).

</details>

### 4. See exactly what a job just did (`@^`)

<details>
<summary>Show the recipe</summary>

A Spark job finished and committed to Iceberg. What did it actually change? The table
only records where it is *now* — but every commit has a parent, so `@^` makes "just
before this ran" addressable. Drop this in as the job's final task; concurrent writers
don't pollute it (their rows land in later snapshots, outside the range):

```bash
# current snapshot vs. its parent = exactly this commit's added / removed / changed rows
lake-sift "iceberg:prod/sales.orders@^" "iceberg:prod/sales.orders" -k order_id
```

Iceberg's own `snapshot.summary` counts *files*, so a one-cell fix reads as
"deleted 2, added 2"; lake-sift reports the actual added/removed/**changed cells**.
(`@^` isolates one commit cleanly when that commit is a single snapshot — see the
caveat under [Iceberg snapshots & branches](#iceberg-snapshots--branches).) When the
job is your **own Python** — an Airflow `PythonOperator`, a Dagster op, a cron script —
[`audit()`](#audit-a-python-job-audit) wraps the same before/after diff around the
block and stays exact even when the write spans several snapshots.

</details>

### 5. Audit a change before you publish it (Write-Audit-Publish)

<details>
<summary>Show the recipe</summary>

Write to an isolated staging branch, diff it against `main`, and only merge if the
diff is what you expect. The non-zero exit code makes it an orchestration gate:

```bash
lake-sift "iceberg:prod/sales.orders@main" "iceberg:prod/sales.orders@staging" -k order_id \
  || echo "staging differs from main — review before publishing"
```

</details>

### 6. Validate a migration, backfill, or export

<details>
<summary>Show the recipe</summary>

Did the Parquet export match the live table? Did a backfill land exactly the rows
you expected? Mix formats freely — the diff reads the same across all of them:

```bash
lake-sift export.parquet "iceberg:prod/sales.orders@1042" -k order_id   # export vs pinned snapshot
lake-sift "delta:/data/sales@11" "delta:/data/sales@12" -k order_id     # audit two Delta versions
```

</details>

### 7. Turn any of the above into a CI gate with a PR comment

<details>
<summary>Show the recipe</summary>

Drop the diff into GitHub Actions: it writes the report to the job summary, posts
it as a sticky PR comment, and fails the check when the data differs. Copy a
workflow from [`examples/github-actions/`](https://github.com/JeonDaehong/lake-sift/tree/main/examples/github-actions):

```yaml
- uses: JeonDaehong/lake-sift@v0
  with:
    left: "iceberg:prod/sales.orders@main"
    right: "iceberg:prod/sales.orders@staging"
    key: order_id
    extras: iceberg
    fail-on-diff: "true"   # block the PR when the data differs
    comment: "true"        # post the diff as a sticky PR comment
```

> **Tip — pin immutable refs.** A diff is only meaningful when both sides are fixed
> points in time. Prefer files, Iceberg **snapshot ids** (`@1042`), or Delta
> **versions** (`@12`); a moving branch like `@main` advances with concurrent
> writes and shows those in-between rows as spurious diffs. See
> [Iceberg snapshots & branches](#iceberg-snapshots--branches) for details.

</details>

## Installation

```bash
pip install lake-sift             # Parquet diffing (no extra deps)
pip install "lake-sift[iceberg]"  # with the Iceberg source (PyIceberg)
pip install "lake-sift[delta]"    # with the Delta source (delta-rs)
pip install "lake-sift[sql]"      # with SQL output-schema prediction (SQLGlot)
pip install "lake-sift[postgres]" # with the PostgreSQL source (psycopg), main only
pip install "lake-sift[redshift]" # with the Redshift source (redshift-connector), main only
pip install "lake-sift[databricks]" # with the Databricks source (databricks-sql-connector), main only
pip install "lake-sift[web]"      # with the web UI (FastAPI + uvicorn)
```

These install the latest release on PyPI (0.6.0). Features marked *(main only)* in this
README are not released yet; to use them, install `main` from git (any extras work the same
way):

```bash
pip install "lake-sift[web] @ git+https://github.com/JeonDaehong/lake-sift.git@main"
```

Or install from source (for development):

```bash
git clone https://github.com/JeonDaehong/lake-sift.git
cd lake-sift
pip install -e ".[dev]"
```

Requires Python 3.10+. The Iceberg, Delta, PostgreSQL, Redshift, Databricks and SQL-prediction sources are optional
extras — Parquet diffing needs no extra dependencies.

An install from source is pure Python. To add the optional
[Rust core](#rust-core-main-only), which computes the file side of a comparison with a database, build with
`LAKESIFT_BUILD_RUST=1` set and a Rust toolchain installed:

```bash
LAKESIFT_BUILD_RUST=1 pip install -e ".[dev]"
```

## Usage

### Command line

```bash
# Compare two files by key
lake-sift a.parquet b.parquet --key id

# Composite key, exclude a volatile column, machine-readable output
lake-sift a.parquet b.parquet -k order_id,line_no -x updated_at --json

# As a CI gate: non-zero exit blocks the change when data differs
lake-sift prod.parquet pr.parquet -k id || echo "data change detected!"
```

Flags: `--key/-k`, `--exclude/-x`, `--columns/-c`, `--json`, `--markdown`,
`--summary`, `--schema-only`, `--structural-only`, `--preview`, `--upstream/-u`,
`--sql-dialect`, `--allow-duplicates`, `--tolerance/-t`, `--ignore-case/-i`,
`--rename`, `--json-columns`, `--latest-by`, `--deleted-flag`, `--changed-after`,
`--memory-limit`, `--engine`, `--explain/--no-explain`, `--sample/-n`, `--top`,
`--show-values`, `--version`.

Work beyond `--memory-limit` *(main only)* goes to temporary files in the system's temp directory
(set `TMPDIR`, or `TEMP` on Windows, to use another disk). Each run makes a `lake-sift-spill-…`
directory of its own there and removes it at the end, also after an error or Ctrl+C. A run that is
killed (`kill`, out of memory, power loss) leaves it behind, with table data in it: delete it once
that run is gone. lake-sift never deletes one it did not make in the same run.

Every thread also needs memory that cannot go to disk. When DuckDB runs out of memory
*(main only)*, the comparison starts over with half the threads, down to one, which takes longer.
It is an error (exit 2) when one is not enough, and at once when a side is a database, so that the
database is not read twice. A higher `--memory-limit` avoids both; the error says so. Limits of a
few hundred MB are too small for some tables with long text, even with one thread.

`--engine bucket` *(main only)* first checksums both sides in buckets of rows by key, in one
scan each, and then compares exactly, as `--engine sql` does, only the rows of the
buckets whose checksums differ; when more than 30% of the buckets differ it compares every
row. The report, the JSON and the exit code are the same as with `--engine sql` (tests compare
the two on random tables). Equal checksums hide a difference only when 64-bit row hashes
collide. For hashes that behave as random that is at most 2^-63 per matching bucket, and the
JSON's `collision_bound` is this times the number of matching buckets. It is an estimate for
ordinary data, not a guarantee against data built to collide: the hashes (DuckDB's `hash()`,
PostgreSQL's `hashtextextended()`, the first half of an md5) are not used as cryptographic
ones. `--engine sql` compares every value and has no such case. Column pairs the bucket scan
cannot fingerprint by the comparison rules below (`TIME`, `INTERVAL`, LIST, STRUCT and MAP
columns, pairs compared as text) are compared by the SQL engine alone. The JSON's `"engine"` field says which engine ran
and why (`used`, `requested`, `reason`, and for the bucket engine the bucket counts), and
stderr prints the same in one line. The default, `--engine auto` *(main only)*, is `bucket`
when a side is a database ([PostgreSQL](#postgresql-tables),
[Redshift and Databricks](#redshift-and-databricks-tables)) and `sql` otherwise.

<a id="rust-core-main-only"></a>
Rust core *(main only)*. Against a database, both sides must compute the same checksum, the md5
of each row's text. When the module `lakesift._rust` is installed, it computes this for the
file side: DuckDB reads the rows and passes them on as Arrow batches. Without the module DuckDB
does all of it in SQL and the answer is the same, only later (tests compare the two number by
number). The JSON's `"engine"` field says who computed each side (`"fingerprint_by"`:
`"rust"`, `"duckdb"`, `"postgres"`, ...) and, if the Rust core was not used where it could have
been, why (`"rust_core"`); stderr has the same. `LAKESIFT_RUST=0` turns it off. An error inside
it ends the run with exit 2; there is no silent second attempt. Two files are not compared with it.

The file side's checksum scan alone, at a 2 GB memory limit:

| Parquet file | Cores | DuckDB SQL | Rust core |
|---|---|---|---|
| 10M rows, 6 columns | 2 | 7.8 s | 2.9 s |
| | 4 | 4.0 s | 1.4 s |
| 5M rows, 24 columns | 2 | 15.7 s | 3.9 s |
| | 4 | 8.0 s | 2.0 s |

The whole comparison ends when the slower side does, and that is usually the database. The same
10M rows against a PostgreSQL 16 table with default settings on the same machine took 8.5 s
with the Rust core and 9.1 s without it, on 16 cores. (`c6id.4xlarge`, Ubuntu 24.04, DuckDB 2.0.1, generated
data, 2026-12-29; median of 2 or 3 runs.)

Inputs that change during the comparison *(main only)*. A local Parquet file is read by every
query of the comparison, so a write in between could mix two versions of it (and with
`--engine bucket`, the checksums and the rows compared could come from different versions).
lake-sift records each input's version before reading and checks it again after the report:

| Input | Read | Checked by |
|---|---|---|
| local Parquet (file, glob, directory) | by every query | size and modification time of each file DuckDB reads |
| remote Parquet (`s3://`, `https://`, ...) | once, into DuckDB | size and last-modified time of each file, to the second; an ETag is not read |
| Iceberg, read through PyIceberg | once | the snapshot id of the loaded metadata |
| Iceberg, data files read by DuckDB ([when](#iceberg-files-read-by-duckdb-main-only)) | by every query | the snapshot id, and size and modification time of each data file |
| Delta | once | the table version loaded first |
| PostgreSQL | in one transaction | its one `REPEATABLE READ` snapshot: later writes are not seen |
| Redshift (not yet verified) | in one transaction | the snapshot of its one `READ ONLY` transaction: later writes are not seen |
| Databricks (not yet verified) | by every query, at one version | the Delta version named in every query (`VERSION AS OF`); the JSON's `"engine"` field says which |

A changed input is an error (exit 2), also after `--json` has been written; the JSON ends with
an `"inputs"` field (`"status": "unchanged" | "changed" | "unchecked"`, and per side how it was
checked), so a reader of the JSON alone can tell. An input that could not be checked (a server
that does not report size and time, a check that failed) has `"unchecked"` in the JSON. If it
is read by every query, the result may mix two versions of it, so that is an error too
(exit 2); if it is read once, stderr names it and the exit code stays. The check of a remote
file can miss a rewrite of the same size within the same second; since it is read once, the
comparison still sees one version of it. In Python, `diff()` does not raise: call
`result.check_inputs()` after reading the result.

Values are masked by default in the report of every output mode *(main only)*: added and
removed rows show their key, changed cells show key, column and `*** → ***` (a NULL stays
`None`), the JSON carries `"values": "masked"`, and `--preview` names partition columns
without their values. `--show-values` prints them; keep it for your own terminal, not for
CI logs.

Error messages are a separate case. lakesift's own errors name files, columns and counts,
never cell values. Errors raised by DuckDB, Arrow or a table library can quote the value
that failed (`Could not convert string '…' to INT64`), so lake-sift masks single-quoted
text in them; a message that prints a value without quotes is not caught. A key column
whose types differ in kind between the sides (text against integer), the common source of
such errors, is refused up front with only the types named.

### Comparison rules

These hold for key columns, value columns, rows of repeated keys (`--allow-duplicates`) and
`--tolerance` alike *(main only)*. They are defined once, in `lakesift.rules`:

- `-0.0` equals `0.0`. `NaN` equals `NaN` and nothing else. `NULL` equals `NULL`; an empty
  string is a value and does not equal `NULL`. A `NULL` key is an error (exit 2). The same
  holds inside LIST, STRUCT and MAP values.
- Strings are compared code point by code point: the NFC and NFD spellings of one word differ.
- Columns of different numeric or temporal types (`BIGINT` vs `DOUBLE`, `DECIMAL` vs
  `DOUBLE`, `DATE` vs `TIMESTAMP`, microseconds vs nanoseconds) are equal only when each value
  converts to the other's type and back unchanged. `2^53 + 1` does not equal the double
  `2^53`. A decimal equals a double when the double is the nearest one to the decimal and
  rounds back to it at the decimal's scale (`0.1` equals `0.1`). A `DATE` equals a
  `TIMESTAMP` at midnight of that day. Columns whose types differ in kind (text vs number)
  are compared as text, and as keys they are refused.
- `--tolerance` applies to scalar numeric columns. Integers and decimals are subtracted
  exactly, in `DECIMAL(38, s)` with the larger scale of the two; a value that does not fit
  there is within tolerance only when exactly equal. An integer or decimal against a float is
  within tolerance when the exact difference of the two stored values is at most the
  tolerance, read as the decimal it is written as (`DECIMAL(38,18)` `123.45` is within `1e-6`
  of the double `123.45`; `2^53 + 1` is within `1` of the double `2^53` but not within `0.5`).
  Only exactly equal counts when the scale of the value or the tolerance is above 36, or a
  value is `10^(37 - s)` or more, `s` the larger of the two scales. Two floats are subtracted
  as doubles. `NaN` and infinities
  are never within tolerance of another value. `--tolerance` and `--ignore-case` do not
  apply inside LIST, STRUCT or MAP columns: those are always compared exactly.
- Timestamps with a time zone and nanosecond precision are compared as UTC `TIMESTAMP_NS`
  (DuckDB's `TIMESTAMPTZ` holds microseconds). From remote Parquet files they are refused
  (exit 2), since they can only be read exactly from local files.
- Nanosecond timestamps and times print in full, as text.
- A changed `DATE` or `TIMESTAMP` before 1582-10-15 whose two values are apart by exactly
  the Julian/Gregorian gap of that date carries the note `possible Julian/Gregorian
  calendar shift`. It is still reported as changed, and a real change can match the gap
  by chance.

### Possible explanations

*(main only)* When cells or keys differ, the report names common causes they fit, and how many
of how many cells fit each:

```text
  possible explanations (still counted as differences):
    s: possible truncation to 5 characters on the right: 40 of 40 changed cells
    t: possible time zone shift of +9h (right minus left): 30 of 30 changed cells, starting at a certain value (10 earlier rows on the left without it)
```

An explanation changes nothing: what it covers is still a difference and the exit code is still
1. It is a possibility, not a finding: a real change can fit a pattern by chance, and one cell
can fit two patterns. The counts are exact, and are the same with both engines.

| Pattern | Named when |
|---|---|
| constant time offset | At least two changed cells (and a tenth of the column's) are apart by the same multiple of 15 minutes up to 14 hours, or by one day in a `DATE` column. Any other offset needs three cells and half of the changed ones. Up to three per column, since daylight saving time gives two. |
| ... that starts or ends somewhere | At least 90% of the rows between the first and the last shifted value have the offset, and there are rows before or after them. |
| cut text | One side is the beginning of the other, and at least two of the cut values (and a tenth of the column's changed cells) have the same length, in characters or in UTF-8 bytes. |
| trailing whitespace, case, or both | The values are equal without them (spaces, tabs and line ends; `lower()`). |
| lost decimals | One side has fewer decimal places and is the other one cut off or rounded there (at least a tenth of the changed cells). Up to 18 places and 18 digits before the point. |
| `NULL` against an empty string | |
| keys | A removed text key that equals an added one without case and trailing whitespace. And a warning when an added or removed key equals *another key of its own side* that way: a system that ignores case or padding keeps only one of the two rows. |

Values stay hidden: a line holds counts, an offset, a length or a number of decimal places.
Where an offset starts is a value of the column, so it prints only with `--show-values`.
The line about `NULL` and an empty string does say that those cells are empty.

The JSON has the same under `"explanations"`: `"items"` (`kind`, `column`, `side`, `fits`, `of`,
details, `text`), `"notes"` and `"status"` (`done`, `off`, or `failed`, which leaves the
comparison's result as it is). With `--engine bucket`, a database side keeps the rows of
matching buckets, so keys that collide with a matched key, and (between two database tables)
where an offset starts, are not looked for there; every output says so in one line (`"notes"` in
the JSON), and `--engine sql` finds them.

Working them out reads every changed cell once more; none is skipped or sampled. On 5M rows (AWS
EC2 `m7i.4xlarge`, 16 vCPU, local Parquet, median of 3, SQL engine):

| Differences | Comparison (DuckDB 1.5.6 / 2.0.1) | Explanations |
|---|---|---|
| 15,000 cells in three columns | 0.4 s / 0.4 s | 0.2 s / 0.2 s |
| all 15M cells of three columns (text, timestamp, `DECIMAL` against `DOUBLE`) | 0.4 s / 0.4 s | 1.3 s / 1.1 s |
| all 5M text keys, some differing in case, some in trailing whitespace, some in both | 0.4 s / 0.4 s | 2.4 s / 2.4 s |

Peak memory was at most 1 GB higher (in the last case). `--no-explain`
(`diff(..., explain=False)`) leaves them out.

### Comparing a copy: renamed columns, JSON, CDC rows

*(main only)* Options for two tables that are meant to be the same but are not stored alike:

```bash
# The lake copy keeps every version of a row, with a log position and a deletion flag
lake-sift postgres:sales.orders delta:s3://lake/cdc/orders -k order_id \
  --latest-by commit_ts,lsn --deleted-flag is_deleted \
  --changed-after updated_at=2026-01-31T09:00:00Z \
  --rename cust_no=customer_id --json-columns attributes --exclude '_etl_*'
```

| Option | What it does |
|---|---|
| `--rename OLD=NEW` | The left side's `OLD` is compared with the right side's `NEW`. Repeatable, or comma-separated. Every other option, `--key` included, uses `NEW`. |
| `--exclude 'PATTERN'` | `*`, `?` and `[...]` match column names (case-sensitive), never a key column. A column that has exactly that name is taken as itself. |
| `--json-columns COLS` | Text columns that hold JSON. Two values are equal when only the order of object keys and the whitespace between tokens differ. Array order counts, and numbers and escapes are compared as written (`1` is not `1.0`). Text that is not JSON, or is nested deeper than 200, is compared as text. A PostgreSQL `json` or `jsonb` column can be compared this way. |
| `--latest-by COLS` | Of the rows with the same key, only the one with the highest value is compared (integers, decimals, dates, timestamps; several columns are compared in order). |
| `--deleted-flag COL` | Rows marked as deleted are left out: a boolean, an integer 0/1, or the text `true`/`false`. `NULL` is not deleted. Applied after `--latest-by`, so a key whose last version is a deletion is gone. |
| `--changed-after COL=TIME` | Keys whose row on the **left** (the source) has a `COL` later than `TIME` are set aside on both sides, since the copy may not have them yet, and are listed apart when they differ. `TIME` is UTC unless it has an offset. A row deleted from the source leaves no time behind, so it still shows as added. |

`--latest-by` and `--deleted-flag` apply to each side that has the column. When only one side
has it, it is not counted as a schema change, and the report says so. Any other column that only
one side has still is a schema change, also when `--exclude` names it.

**What an option leaves out is always counted**, in the text, Markdown and JSON output, also
when nothing else differs:

```text
= no differences in what was compared
  left out or counted as equal by options:
    --latest-by: 1,204 rows on the right replaced by a later one
    --deleted-flag: 31 rows on the right marked as deleted
    --json-columns: 88 differing cells counted as equal: attributes (88)
```

`--tolerance` and `--ignore-case` report the cells they count as equal the same way. For
`--exclude` and `--columns` the columns are named; they are not read, so the differences in them
are not known. The JSON has all of it under `"left_out"` (`option`, `what`, `count`, `text`, and
the side or columns), and the set-aside keys that differ under `"changed_after"`.

These are errors (exit 2), not a guess:

- rows were left out and none remains on either side: nothing was compared, so it is not "equal";
- `--latest-by` finds two rows of a key with the same highest value, or a `NULL` among several
  rows of a key. Add a column that orders them, such as a log sequence number;
- an option names a column that is missing, is in the key, or is taken by another option; a
  pattern matches nothing; the flag holds another value. (A plain `--exclude` name that neither
  side has is allowed, as before, and is reported.)
- `--changed-after` with `--allow-duplicates`, or any of the new options with `--schema-only` or
  `--preview`.

Both engines give the same result. A database side whose rows or column names an option changes
(`--rename` on the left, `--latest-by`, `--deleted-flag`, `--changed-after`) is read whole and
compared by the SQL engine; stderr and the JSON's `"engine"` field say why. With
`--allow-duplicates`, rows of a repeated key are compared exactly, without `--json-columns`,
`--tolerance` or `--ignore-case`.

### Schema-only checks (pre-execution gate)

<details>
<summary>Show details</summary>

`--schema-only` compares just the two **schemas** — no `--key`, and **no data is
read** (Iceberg/Delta report their schema from metadata; Parquet reads only the
footer). It reports added / removed / retyped columns and nothing else, so it is a
fast structural gate you can run *before* materializing rows — e.g. to catch a
dropped or retyped column that would break a downstream contract.

```bash
# Did the freshly built table drift from the live one's schema? (data is never read)
lake-sift "iceberg:prod/sales.orders@main" "delta:/build/sales.orders" --schema-only
# ~ column amount: INTEGER → DOUBLE
# - column discount (DOUBLE)
```

Exit codes are the usual `0` / `1` / `2`, so it drops into CI the same way. From
Python, use `schema_diff(left, right)` — it returns a `DiffResult` carrying only
`schema_changes` and owns no live connection.

#### Predicting a query's output schema before it runs

The schema check can move even further left — *before the pipeline runs at all*.
`SqlSchemaSource` uses [SQLGlot](https://github.com/tobymao/sqlglot) to infer the
**output schema of a SQL query** from the schemas of its upstream tables, without
executing it or reading a row. Pair the prediction with the live table's schema to
catch a breaking change in code review, the way a reasoner checks an ontology before
it is used:

```python
from lakesift import schema_diff, SqlSchemaSource, IcebergSource

pred = SqlSchemaSource(
    "SELECT id, CAST(amount AS DOUBLE) AS amount FROM orders WHERE status = 'paid'",
    upstreams={"orders": IcebergSource.from_catalog("prod", "sales.orders")},
)
# current live schema (left) vs the schema this query *would* produce (right)
with schema_diff(IcebergSource.from_catalog("prod", "sales.orders"), pred) as r:
    for c in r.schema_changes:
        print(c.kind, c.column)          # e.g. removed discount / type_changed amount
```

The same check is available from the CLI: pass the query as a `sql:<file.sql>`
operand and name each input table with `--upstream/-u NAME=SOURCE` (the source is an
ordinary operand — a Parquet path, `iceberg:…`, or `delta:…`). It only applies under
`--schema-only`:

```bash
# current live schema vs the schema model.sql *would* produce — no data read
lake-sift "iceberg:prod/sales.orders" "sql:model.sql" --schema-only \
  -u orders="iceberg:prod/sales.orders" -u customers=customers.parquet
# ~ column amount: INTEGER → DOUBLE
# - column discount (DOUBLE)

# structure only (ignore best-effort type predictions); --sql-dialect for non-DuckDB SQL
lake-sift "iceberg:prod/sales.orders" "sql:model.sql" --schema-only --structural-only \
  --sql-dialect snowflake -u orders="iceberg:prod/sales.orders"
```

Upstream schemas are read from ordinary sources (metadata only), so the whole
prediction touches no data and needs no warehouse. **Structural** prediction (which
columns are added / dropped / renamed) is reliable; **types** are best-effort — for a
purely structural gate, use `--structural-only` (CLI) or `schema_diff(...,
compare_types=False)` (Python). Requires the `sql` extra (`pip install
"lake-sift[sql]"`).

**Column projection (pushdown).** When you narrow the comparison with `--columns`
or `--exclude`, lake-sift reads only the key plus the compared columns from each
source — pushed down to the scan, so Iceberg/Delta/Parquet never materialize
columns you don't compare. A consequence: added/removed rows then show only those
columns. Schema changes are still detected across the *full* schema (read from
metadata), so a dropped or retyped column is reported even when it isn't compared.
Without these flags, the full rows are read and shown as before. A column named in
`--columns` that exists on *neither* side is treated as an error (exit `2`) rather
than silently ignored, so a typo can't quietly turn a CI gate into a no-op.

</details>

### Metadata-only diff preview

<details>
<summary>Show details</summary>

`--preview` answers *"is it worth running the real diff, and what would it cost?"* — from
the table's metadata alone, reading **no data at all**. It is the value-level counterpart
to `--schema-only`: that gate moves a *schema* check before the pipeline runs, this one
bounds a *value* diff before it reads a byte.

It works because of one fact about the lakehouse: **data files are immutable, and
snapshots share them.** A file present on both sides is provably yielding identical rows
on both sides, so it can be excluded without opening it:

> real diff ⊆ rows in (left-only files ∪ right-only files)

That is a **sound upper bound** — never a false negative. Per-column bounds in the
manifests tighten it further: a left-only file whose **key range** overlaps no right-only
file cannot share a key with the other side, so its rows are pure removals — no cell of
theirs can have "changed". When nothing overlaps at all, the change is provably a pure
append/delete: not one existing row was touched.

```bash
# What could this snapshot change? (a few manifest reads; no data files opened)
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id --preview

# Audit a WAP staging branch before merging — instantly
lake-sift "iceberg:prod/sales.orders@main" "iceberg:prod/sales.orders@staging" -k order_id --preview

# JSON / Markdown for a CI step summary or PR comment
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id --preview --json
```

`--key` is optional: without it you still get the cost (files/rows/bytes/partitions), and
with it you also get the key-range proofs. Exit codes follow the usual convention, with a
sharper meaning: **`0` = provably identical** (no file differs — certain, with no data
read), `1` = the sides *may* differ, `2` = error.

**What it proves, and what it doesn't.** These are the honest limits:

| Claim | Status |
|---|---|
| No file differs → the sides are **identical** | Proven |
| Key ranges don't overlap → **no existing row was modified** | Proven |
| `provably added` / `provably removed` row counts | Lower bounds on the real diff |
| `may have changed: at most N` | Upper bound on the real diff |
| Files differ → the *values* differ | **Not** implied — a compaction rewrites files without changing a value, so the bound is loose but never wrong |
| A column is **unchanged** | **Not** provable — bounds are aggregates, and values can permute inside an unchanged range |

Preview never claims more than it can prove, so a `0` is safe to gate on and a non-zero
means "read the data to know". Requires the `iceberg` extra; both sides must be Iceberg
sources (any other source exits `2` rather than silently guessing). It is most useful on
two snapshots/branches of the *same* table, where file sharing is high — on unrelated
tables it stays correct and simply reports that a full scan is needed.

Two details follow from "a shared file must yield identical rows on both sides":

- **Merge-on-read deletes are handled.** A delete file is part of a data file's identity,
  so a shared data file carrying a different delete set is correctly treated as differing.
  The same goes for the column projection: the same bytes read through a different
  `selected_fields` are not the same rows, and are not reported as shared.
  A file with deletes counts toward the upper bound only: its `record_count` includes rows
  the deletes remove, so it adds nothing to `provably added` / `provably removed`.
- **Key columns need NULL counts.** Bounds leave NULLs out, and a diff refuses a NULL key.
  The key-range proofs are made only when every file on both sides records zero NULLs in
  each key column; otherwise the preview says the key may hold NULL *(main only)*.
- **Float keys need NaN counts.** Iceberg leaves NaN out of float bounds, but a diff pairs
  NaN keys. A float key's bounds are used only when the file records zero NaNs; PyIceberg's
  writer records none, so for its tables a float key proves nothing. A key column whose
  type differs between the sides is not used for proofs either.
- **A `row_filter` cannot be previewed** (exit `2`). Manifests count *whole files*, and
  planning only prunes files that cannot match — nothing says how many rows inside a
  surviving file pass the filter. Every count would be an overcount, so preview refuses
  rather than report a number that isn't true. Preview the unfiltered source, or run the
  full diff (which filters normally).

From Python, `preview(left, right, key=[...])` returns a `PreviewResult`; it reads no data
and owns no connection, so it needs no closing:

```python
from lakesift import preview, IcebergSource

p = preview(
    IcebergSource.from_catalog("prod", "sales.orders", ref="main"),
    IcebergSource.from_catalog("prod", "sales.orders", ref="staging"),
    key=["order_id"],
)
p.is_empty()          # True -> provably identical, and nothing was read
p.is_pure_append()    # True -> no existing row can have been modified
p.rows_to_scan        # what a real diff would still have to read
p.scan_fraction       # ... as a share of a full diff (0.0 - 1.0)
p.max_changed_rows    # upper bound on rows whose cells may have changed
p.partitions_touched  # [{"dt": "2026-07-15"}, ...]
p.to_dict()           # / p.to_json()
```

</details>

### Iceberg snapshots & branches

<details>
<summary>Show details</summary>

Either operand may be an Iceberg table instead of a file, using the form
`iceberg:<catalog>/<namespace>.<table>[@<snapshot_id-or-ref>[^]]`. After `@`, an
integer is a snapshot id and anything else is a **branch or tag name**. Catalog
connection details are read from PyIceberg's standard config
([`~/.pyiceberg.yaml`](https://py.iceberg.apache.org/configuration/) or
`PYICEBERG_*` environment variables) — lake-sift only references a catalog by name.

> **Reproducible diffs — pin an immutable ref.** A diff is only meaningful when
> both sides are fixed points in time. A **snapshot id** (`@1042`) is immutable, so
> the same command always yields the same result. A **branch/tag** (`@main`) is a
> *moving* pointer — concurrent writes advance it, so a table diffed against a live
> branch shows rows written in between as spurious added/removed. Diff **files**
> (immutable by nature), **snapshot ids**, or **Delta versions** for a stable gate;
> reserve moving refs for the WAP pattern below, where the staging branch is
> *isolated* from `main` and both sides only move under your control. For a CI gate,
> capture the snapshot id at read time and pin it, rather than re-reading `@main`.

```bash
# Diff two snapshots of the same Iceberg table (audit a change)
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id

# Mix sources freely: validate a Parquet export against the live table
lake-sift export.parquet "iceberg:prod/sales.orders" -k order_id
```

**Isolate a single commit with `@^`.** Append `^` to an Iceberg operand to reference
that snapshot's **parent**. This makes "the table just before my job ran" addressable
from a table that only records where it is now — diff the current snapshot against its
parent to see exactly what the last commit did, no matter what else ran concurrently
(concurrent writes land in later snapshots, outside the range):

```bash
# What did the most recent commit change? (current snapshot vs. its parent)
lake-sift "iceberg:prod/sales.orders@^" "iceberg:prod/sales.orders" -k order_id

# The final task of a Spark job that just wrote the table — self-contained, no
# "before" state to capture up front:
#   lake-sift "iceberg:prod/sales.orders@^" "iceberg:prod/sales.orders" -k order_id --markdown
```

`@^` also composes with an explicit snapshot (`@1042^`) or a branch head (`@main^`).

> **Caveat — one logical change, one snapshot.** `@^` steps back exactly one snapshot,
> so it isolates a commit cleanly only when that commit *is* one snapshot. Spark's
> `INSERT INTO`/`MERGE` commit atomically and fit. Some writers split a change across
> two snapshots (pyiceberg's `overwrite` emits a DELETE then an APPEND), where `@^`
> would step back only half of it. When in doubt, stamp the before/after snapshot ids
> yourself around the job and diff those.

**Write-Audit-Publish (WAP).** Write your changes to a staging branch, audit them by
diffing against `main`, and only publish (merge) if the diff is what you expect. The
non-zero exit code makes this a CI/orchestration gate:

```bash
# Audit the staging branch before merging it into main
lake-sift "iceberg:prod/sales.orders@main" "iceberg:prod/sales.orders@staging" -k order_id \
  || echo "staging differs from main — review before publishing"
```

Requires the `iceberg` extra (`pip install "lake-sift[iceberg]"`). For finer
control (branch/tag `ref`, row filters, field projection, an already-loaded table) use
`IcebergSource` from the Python API.

*(main only)* Position delete files and deletion vectors are applied while reading. A snapshot
with equality delete files is an error (exit 2): PyIceberg cannot apply them, so compact the
table first. The table metadata is loaded once, so a commit made during the comparison is not
seen.

</details>

### PostgreSQL tables

<details>
<summary>Show details</summary>

*(main only)* Either operand may be a PostgreSQL table or view:
`postgres:[<service>/][<schema>.]<table>`. The schema defaults to `public`. As in SQL, a bare
name is folded to lower case and a double-quoted one is kept as written
(`'postgres:sales."OrderLines"'`).

```bash
# Is the table migrated to the lakehouse the same as the one in PostgreSQL?
export PGHOST=db.internal PGDATABASE=shop PGUSER=reader   # password: ~/.pgpass or PGPASSWORD
lake-sift postgres:sales.orders "delta:s3://lake/sales/orders" -k order_id

# Two servers: name each by its entry in pg_service.conf
lake-sift postgres:old/sales.orders postgres:new/sales.orders -k order_id
```

Requires the `postgres` extra (`pip install "lake-sift[postgres]"`) and PostgreSQL 14 or newer
with UTF8 encoding.

**Connection.** Only libpq's own places are read: the `PG*` environment variables (`PGHOST`,
`PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `PGSSLMODE`, ...), the service file
(`pg_service.conf`, named by `<service>/`) and the password file (`.pgpass`). An operand that
looks like a connection string or URL is refused, so a password never has to be typed on a
command line, and none is printed in errors or written to the report.

**Read-only.** The session is set to read-only, every query runs in a `READ ONLY`
transaction, and lake-sift refuses before sending any statement that is not a single `SELECT`,
`SET`, `BEGIN`, `ROLLBACK` or `SHOW` (or a `LOCK TABLE ... IN ACCESS SHARE MODE`, see below).
The user needs only `SELECT` on the table (and `USAGE` on its schema). Table and column names
are always quoted. Row-level security is turned off for the session (`row_security = off`), so a
table or view whose policy would hide rows from the user is an error (exit 2) instead of a
comparison of only the visible rows; connect as the table owner or a role with `BYPASSRLS`.
The session settings the comparison depends on are set again inside each transaction and read
back, so a connection pooler that drops them makes the run fail instead of compare wrongly.

**What is read.** With the default engine the bucket scan runs inside PostgreSQL: it computes
one checksum per bucket of rows, and only the rows of the buckets whose checksums differ are
read into lake-sift and compared exactly. If more than 30% of the buckets differ, every row is
read. The scan and the read run in one `REPEATABLE READ READ ONLY` transaction, so they see
one snapshot; two tables on the same server share one snapshot. The table is locked in
`ACCESS SHARE` mode before the snapshot is taken, the weakest lock, so a `TRUNCATE` or a
table-rewriting `ALTER TABLE`, which would make it look empty to the snapshot, waits until the
comparison ends (and the comparison waits at most 60 s for one already running). The columns
are read from the catalog before the transaction and checked again inside it; if they changed,
the run is an error (exit 2). PostgreSQL cannot lock a materialized view or a foreign table this
way, so naming one is an error (exit 2). A view that reads one is compared, but only the ordinary
tables under the view are locked, and row-level security on the server behind a foreign table is
not seen: rows it hides are not compared. A Parquet, Iceberg or Delta
side is not at the same point in time as the database: rows written to PostgreSQL after the
snapshot are not seen, and only the file side is checked for a change afterwards. stderr and
the JSON's `"engine"` field say how many rows were read from each database, and when the
snapshot was taken. `--engine sql` reads every row in one such transaction.

10M equal rows of 6 columns in Parquet and in PostgreSQL 16, with the server on default settings
and on the same machine as lake-sift (`c6id.4xlarge`, 2026-12-29):

| Key | bucket scan (default) | `--engine sql` |
|---|---|---|
| `bigint` primary key | 8.5 s | 17.7 s |
| `bigint`, no index | 9.8 to 10.4 s | 18.2 s |
| `bigint` and `text`, no index | 17.7 s | 18.5 s |

**Duplicate keys.** PostgreSQL looks for them in a second query of the same transaction, which
sorts only the keys. When a unique index already guarantees that there are none, that query is
left out, and the JSON's `"engine"` field says so (`"duplicate_key_check": {"right": "not needed:
unique index orders_pkey"}`), as does stderr. This is done only for an ordinary table without
partitions or inheritance children, and a valid unique index or constraint that is not partial,
not deferrable and not on an expression, whose columns all belong to the key; and only if the key
is compared as it is stored (not a `bigint` with a `DOUBLE`, and no float key). In every other
case the query runs. NULL keys are always looked for. If an index is corrupt and the table does
hold a key twice, a copy without the second row still shows as different, but a copy with the
same two rows is reported as identical instead of as an error.

**Types.** Every compared column is read as a type that holds each value exactly, and the
[comparison rules](#comparison-rules) apply as for files:

| PostgreSQL | compared as |
|---|---|
| `smallint`, `integer`, `bigint` | `SMALLINT`, `INTEGER`, `BIGINT` |
| `numeric(p,s)`, p ≤ 38 | `DECIMAL(p,s)` |
| `real`, `double precision` | `FLOAT`, `DOUBLE` |
| `boolean` | `BOOLEAN` |
| `text`, `varchar(n)`, `character(n)` | `VARCHAR` (`character(n)` without its trailing spaces, as PostgreSQL compares it) |
| `date` | `DATE` |
| `timestamp`, `timestamptz` | `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE` (microseconds, UTC) |
| `time` | `TIME` (every row is read: the bucket scan has no `TIME` checksum) |
| `uuid`, `bytea` | `UUID`, `BLOB` |

Any other type in a compared column is refused (exit 2) with the column and the reason:
`numeric` without precision and scale or with more than 38 digits, `interval`, `money`,
`json`/`jsonb`, arrays, enums, `timetz`, geometric and network types. Leave such a column out
with `--exclude`, or compare a view that casts it. A value the type cannot hold
(`NaN` in a `numeric`, `infinity` in a `date` or `timestamp`) is an error (exit 2); dates and
timestamps before the common era are compared. Pairs the bucket scan cannot checksum by the rules (a `numeric` against a
float, `time`) are compared by reading every row, and the report says so. `--preview` does not
read databases.

PostgreSQL against Parquet, Iceberg, Delta and PostgreSQL is tested on random synthetic tables
against the comparison rules, on PostgreSQL 14, 16 and 17.

</details>

### Redshift and Databricks tables

> **Not yet verified against the real services.** This part of lake-sift was written from the
> official documentation of Amazon Redshift and Databricks. No test has connected to either
> service. Its SQL is tested on stand-ins: PostgreSQL with substitute functions for Redshift, a
> local Apache Spark with Delta Lake for Databricks. This project's CI does not install Spark, so
> it always skips the Databricks half of those tests; they are run by hand. Try it on a table
> whose answer you know before you rely on it, and please report what you see.

<details>
<summary>Show details</summary>

*(main only)* Either operand may be a table in Redshift or a Delta table in Databricks:

```bash
# Redshift against the Delta table it was migrated to
export REDSHIFT_HOST=... REDSHIFT_DATABASE=shop REDSHIFT_USER=checker REDSHIFT_PASSWORD=...
lake-sift redshift:sales.orders "delta:s3://lake/sales/orders" -k order_id

# A Databricks table (Unity Catalog) at version 12 against its Redshift source
export DATABRICKS_SERVER_HOSTNAME=... DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/... DATABRICKS_TOKEN=...
lake-sift redshift:sales.orders databricks:main.sales.orders@12 -k order_id
```

| | Redshift | Databricks |
|---|---|---|
| operand | `redshift:[<service>/][<schema>.]<table>` | `databricks:[<profile>/]<catalog>.<schema>.<table>[@<version>]` |
| extra | `lake-sift[redshift]` | `lake-sift[databricks]` |
| connection | `REDSHIFT_HOST`, `REDSHIFT_PORT` (5439), `REDSHIFT_DATABASE`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`, `REDSHIFT_SSLMODE` (`verify-full` or `verify-ca`); or a service of `pg_service.conf` | `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`; or a profile of `.databrickscfg` with `host`, `token` and `http_path` or `warehouse_id` |
| compute | a cluster or Serverless workgroup, by user and password | a SQL warehouse, by access token |
| tables | ordinary local tables | managed and external Delta tables in Unity Catalog |
| one point in time | one `READ ONLY` transaction (its snapshot) | one Delta version, named in every query; the newest at the start unless `@<version>` is given |

A connection string as an operand is refused, and no password or token is printed. lake-sift
sends only statements that read (`SELECT`, `SET`, `SHOW`, `EXPLAIN`, `DESCRIBE`, and `BEGIN READ
ONLY` / `ROLLBACK` on Redshift). As with PostgreSQL, the service computes the bucket checksums
and only the rows of differing buckets are read. Two warehouse tables are each read at their own
point in time, never a shared one.

**What is refused (exit 2).** A comparison that could say "same" without having seen every row and
every value is an error instead:

- **Hidden rows and masked values.** Redshift: a table whose plan shows row-level security for this
  user, or with any dynamic data masking policy attached. Redshift shows masking policies only to
  a superuser or a user with the role `sys:secadmin`, so **any other user is refused**.
  Databricks: a table with a row filter, a column mask, or an inherited policy of either kind.
  Listing the policies needs `READ METADATA` or `MANAGE` on the table, or owning it.
- **Views**, materialized views, external and shared tables, shallow clones: they can hide rows or
  lie outside the snapshot.
- **A table that changes underneath.** Redshift: the first query of the transaction reads the table,
  and lake-sift checks that it then holds the lock that keeps `TRUNCATE`, `DROP` and `ALTER` out.
  Databricks: the table must be the same one at the end as at the start.
- **A result cut short.** The rows read must equal the counts of the bucket scan, and those the
  table's `count(*)`.
- **A service that prints values differently than documented.** Before comparing, lake-sift has the
  service print known values (numbers, dates, text, hashes) and checks each one.
- **Session settings that did not hold**: UTC, no result cache (Redshift), ANSI mode (Databricks),
  text compared exactly rather than ignoring case.

One gap is known on Redshift: a `TRUNCATE` that commits in the instant between the snapshot and the
lock makes the table look empty. That shows as removed or added rows, not as "same", unless the
other side is empty too.

**Types.** Integers, `DECIMAL(p,s)`, `REAL`/`FLOAT`, `DOUBLE`, `BOOLEAN`, text, `DATE`, timestamps
with and without time zone, and binary (Redshift `VARBYTE` up to 32,767 bytes) are read exactly;
Redshift `TIME` is compared by reading every row. Redshift `CHAR(n)` is read without its padding;
trailing spaces of `VARCHAR` count. Other types (`SUPER`, `ARRAY`, `MAP`, `STRUCT`, `VARIANT`,
`INTERVAL`, geometry, a string with a collation other than `UTF8_BINARY`, Redshift `VARCHAR`
longer than 65,535 bytes) are refused by name; leave them out with `--exclude`. A decimal against
a float is compared by reading every row.

**Memory.** The Redshift driver holds a whole result in memory. When most buckets differ, or with
`--engine sql`, that is every row of the table.

</details>

### Delta tables

<details>
<summary>Show details</summary>

Either operand may be a Delta Lake table, using the form
`delta:<path-or-uri>[@<version>]`. The path is a local directory or any URI
delta-rs understands (`s3://`, `abfs://`, …); `@<version>` pins a table version
for time travel.

```bash
# Diff two versions of the same Delta table (audit a change)
lake-sift "delta:/data/sales@11" "delta:/data/sales@12" -k order_id

# Mix sources freely: validate a Parquet export against a cloud Delta table
lake-sift export.parquet "delta:s3://lake/sales" -k order_id
```

Requires the `delta` extra (`pip install "lake-sift[delta]"`). For finer control
(column projection, predicate filters, storage credentials, an already-loaded
table) use `DeltaSource` from the Python API.

*(main only)* A table with deletion vectors or column mapping is read through delta-rs's query
engine, which applies them; `filters` are not supported for such a table (exit 2). A reader
feature delta-rs cannot read, such as type widening in deltalake 1.7, is an error (exit 2).
The version is fixed when the table is first loaded, so a commit made during the comparison is
not seen.

</details>

### Deployment gate — attributing a value diff to a code change

<details>
<summary>Show details</summary>

A value diff of *yesterday's production table* vs *today's freshly built table* is
**confounded by time**: it mixes the pipeline change you want to review with source
rows that arrived in between, and you cannot separate them — so it is meaningless as
a gate for a *code* change. The fix is to remove the time variable: pin **one
immutable input snapshot**, run the **old** code and the **new** code against that
same input, and diff the two outputs. Both runs read identical bytes, so every
difference is caused by the code change.

```
pinned input  ─┬─▶  OLD sql  ─▶  output_old ─┐
(immutable)    │                             ├─▶  lake-sift diff  ─▶  gate (exit 0/1)
               └─▶  NEW sql  ─▶  output_new ─┘
```

lake-sift is the comparator on the right; the thin "pin, run old, run new"
orchestration on the left is a copy-pasteable recipe in
[`examples/deployment-gate/`](https://github.com/JeonDaehong/lake-sift/tree/main/examples/deployment-gate) (single-node DuckDB, no
warehouse — the framework-free analogue of Datafold / SQLMesh `table_diff`). Try it
with zero setup:

```bash
python examples/deployment-gate/run_gate.py --demo
```

This complements the two static gates above: `--schema-only` (+ `sql:` prediction)
catches a *schema* break before the pipeline runs; the deployment gate catches how
the *values* move once it does.

</details>

### GitHub Action

<details>
<summary>Show details</summary>

Run the diff as a CI step: it writes the Markdown report to the job summary,
optionally posts it as a sticky pull-request comment, and (by default) fails the
check when the datasets differ — turning any of the diffs above into a merge gate.

```yaml
- uses: actions/setup-python@v5
  with:
    python-version: "3.12"

- uses: JeonDaehong/lake-sift@v0
  with:
    left: "iceberg:prod/sales.orders@main"
    right: "iceberg:prod/sales.orders@staging"   # audit the WAP staging branch
    key: order_id
    extras: iceberg          # install the source format(s) you use
    fail-on-diff: "true"     # block the PR when the branches differ
    comment: "true"          # post the report as a sticky PR comment
  env:
    PYICEBERG_CATALOG__PROD__URI: ${{ secrets.ICEBERG_CATALOG_URI }}
```

Key inputs: `left`, `right`, `key` (required); `columns`, `exclude`, `tolerance`,
`ignore-case`, `allow-duplicates`, `sample` (passed through to the CLI); `extras`
(`iceberg` / `delta` / `iceberg,delta`), `version`, `fail-on-diff`, `comment`.
Outputs: `diff` (`true`/`false`), `exit-code`, `report` (path to the Markdown file).
The action fails, rather than passes, when a required input is blank, a boolean input is
anything but `true`/`false`, or lake-sift exits without printing a finished diff report.
Inputs are never read as command-line options, so `left: --version` is a missing file,
not a version screen. The diff report (in the job log, job summary and PR comment) never
carries cell values: keys, column names and counts only, with no input to turn values on.
Error messages in the job log are masked on a best-effort basis (see above). With a
lake-sift too old to mask values, the action asks for the summary only. Key values are
still shown, so do not gate on a key that is itself personal data in a public repository.
Lakehouse credentials are supplied by your workflow's `env`/`secrets` — the action
only invokes lake-sift. Full examples live in
[`examples/github-actions/`](https://github.com/JeonDaehong/lake-sift/tree/main/examples/github-actions).

**Versioning.** `@v0` is a moving tag that always points at the latest `0.x`
release — convenient, and safe while the API is pre-1.0. Pin an exact release
(`@v0.6.1`) if you'd rather opt into upgrades deliberately.

</details>

### Python API

<details>
<summary>Show details</summary>

The CLI is a thin wrapper over the library — both share the same core.

The result owns a live DuckDB connection (rows/cells are streamed), so use it as a
context manager. `added`/`removed`/`changed_cells` return a fresh **iterator** on each
access — use `summary()` for counts and `list(...)` for the full list.

```python
from lakesift import diff, ParquetSource

with diff(
    left=ParquetSource("a.parquet"),
    right=ParquetSource("b.parquet"),
    key=["id"],
    exclude=["updated_at"],
) as result:
    result.is_empty()      # True when there is no difference (the common CI check)
    result.summary()       # {"added": 1, "removed": 1, "changed": 1, "changed_cells": 1, "schema_changes": 0}
    result.schema_changes  # [SchemaChange(...), ...]
    result.added           # iterator of rows only on the right
    result.removed         # iterator of rows only on the left
    result.changed_cells   # iterator of CellChange(key=..., column=..., old=..., new=...)
    result.to_json()
```

`IcebergSource` reads through PyIceberg and accepts a loaded table directly, or loads
one from a catalog — with optional snapshot pinning, **branch/tag `ref`** (for
Write-Audit-Publish), `parent=True` (the resolved snapshot's parent, i.e. `@^`), row
filter, and field projection pushed down to the scan:

```python
from lakesift import diff, IcebergSource

# Audit a staging branch against main before publishing (WAP)
main = IcebergSource.from_catalog("prod", "sales.orders", ref="main")
staging = IcebergSource.from_catalog(
    "prod", "sales.orders", ref="staging",
    row_filter="region = 'EU'",          # narrow the scan before diffing
)

with diff(main, staging, key=["order_id"]) as result:
    print(result.summary())

# Or isolate what the latest commit did: current snapshot vs. its parent
before = IcebergSource.from_catalog("prod", "sales.orders", parent=True)
after = IcebergSource.from_catalog("prod", "sales.orders")
with diff(before, after, key=["order_id"]) as result:
    print(result.summary())
```

#### Audit a Python job (`audit()`)

When the job is your own Python, you don't need to capture "before" by hand. Wrap the
block in `audit()`: it stamps the Iceberg table's snapshot on entry, again on exit, and
diffs the two — so `result` is exactly what the job added, removed, or changed.

```python
from lakesift import audit

with audit(table, key=["order_id"]) as a:
    run_nightly_backfill(table)      # commits one or more snapshots to `table`

if not a.result.is_empty():          # the job touched existing rows — inspect before publishing
    print(a.result.summary())        # {"added": 12480, "removed": 0, "changed": 3, ...}
a.close()                            # release the result's DuckDB connection
```

It is orchestrator-agnostic (the block is just Python) and forwards extra keyword
arguments to `diff()` (`exclude`, `columns`, `tolerance`, `ignore_case`,
`allow_duplicates`). Unlike `@^`, which infers "before" as the current snapshot's parent,
`audit()` records the real before/after snapshot ids — so it stays exact even when the
write commits *several* snapshots (a pyiceberg `overwrite` emits a DELETE then an APPEND;
`audit()` captures both). If the block raises, no diff is taken and the error propagates.
Isolation is by time window, not author: a concurrent writer to the same table lands in
the range too — use a WAP branch when you need hard isolation. Requires the `iceberg`
extra.

`DeltaSource` reads a table through delta-rs and accepts a path/URI or an
already-loaded `DeltaTable`, with optional version time travel, column
projection, predicate filters, and storage credentials:

```python
from lakesift import diff, DeltaSource

left = DeltaSource("/data/sales", version=11)
right = DeltaSource(
    "/data/sales", version=12,
    columns=["order_id", "amount", "status"],  # project before diffing
)

with diff(left, right, key=["order_id"]) as result:
    print(result.summary())
```

</details>

### Web UI

<details>
<summary>Show details</summary>

A small run-history dashboard over the same engine — for when you'd rather click than
type, or want a shared record of who diffed what. It never re-implements comparison logic;
it drives the same `diff` / `schema_diff` / `preview` the CLI does and keeps a history of
the runs.

```bash
pip install "lake-sift[web]"
lake-sift web                       # serves http://127.0.0.1:7438
lake-sift web --host 0.0.0.0 --port 7438 --db ~/.lake-sift/history.db
lake-sift web --show-values         # store and show cell values (keep it on your own machine)
```

> **Security:** the web UI has no authentication. On the default loopback bind it refuses
> cross-site form posts and foreign `Host` headers (CSRF / DNS rebinding; *main only*, 0.6.0
> does not refuse them). With
> `--host 0.0.0.0`, anyone who can reach the port can run diffs with the server's
> credentials — put it behind an authenticating proxy.

The default port is **7438** (`SIFT` on a phone keypad) — chosen to avoid the usual
open-source ports (Airflow/Jenkins 8080, Superset 8088, Grafana 3000, …).

- **Runs** — every diff/schema/preview run with a status badge (identical · differences ·
  schema change · running · error), what was compared, a colour strip of that comparison's
  recent runs *(main only)*, and how long it took.
- **New diff** — a form for the two sources, key, and options; the same source syntax as the
  CLI (`iceberg:…`, `delta:…`, a Parquet path).
- **Grid** *(main only)* — one row per comparison (both sides without their pinned version, and
  the same mode, key and options: a schema-only or one-column run never colours the full diff's
  row) and one column per day, hour or minute, each cell coloured by the latest run in it and linked to
  that run. The day-by-day view of a migration that is loaded every night.
- **Run detail** — summary tiles, schema changes, changed cells and a re-run / edit / delete
  action. *Main only:* the history strip of the same comparison, changed columns with bars,
  example rows by key, and all stored changed cells. Values other than the key show as
  `***` unless the server runs with `--show-values`. A running diff refreshes itself until
  it lands.
- **Theme** *(main only)* — light and dark, following the system setting until you press the Theme button.
- **Connections** — a read-only view of what this server can reach (see below).

Run history is stored in a SQLite file (default `~/.lake-sift/history.db`). Only the diff
*result* is saved — the row/cell listing is capped (200 rows / 500 cells); your data files
are never copied into it. *Main only:* by default a run stores keys, column names and
counts, with every other value masked; `lake-sift web --show-values` stores and shows the
values. Runs saved by an older version (which stored values) are left in the file and shown
masked, in the page and at `/runs/<id>/json`; delete them from the UI to remove them.

> The UI is not a scheduler. It has no cron, DAGs, retries, or auth — for orchestration,
> call the CLI from Airflow/Dagster/CI and (optionally) run the UI alongside as a viewer.

#### Deploying it — connections & credentials

**lake-sift stores no credentials.** It reads your data through the environment the server
process already runs in, exactly like the CLI. There is no lake-sift-specific connection
file; each source uses its ecosystem's standard configuration:

- **Iceberg** — the catalog connection and its object-store credentials come from PyIceberg's
  standard config, [`~/.pyiceberg.yaml`](https://py.iceberg.apache.org/configuration/) (or
  `PYICEBERG_CATALOG__*` env vars):

  ```yaml
  # ~/.pyiceberg.yaml
  catalog:
    prod:                              # referenced as  iceberg:prod/<namespace>.<table>
      type: rest
      uri: https://catalog.example.com
      warehouse: s3://my-bucket/warehouse
      s3.access-key-id: ...
      s3.secret-access-key: ...
      s3.region: ap-northeast-2
  ```

- **S3 / remote Parquet & Delta** — the standard AWS environment: `AWS_*` env vars, a shared
  profile (`~/.aws/credentials`), or an instance/IRSA role. A `s3://…` Parquet path is read
  through DuckDB's `httpfs` (loaded automatically) using a credential chain, so no extra
  config is needed beyond the AWS environment:

  ```bash
  export AWS_ACCESS_KEY_ID=...
  export AWS_SECRET_ACCESS_KEY=...
  export AWS_REGION=ap-northeast-2
  lake-sift web --host 0.0.0.0
  ```

- **Relational databases** — lake-sift does not connect to Postgres/MySQL/etc. directly; it
  diffs lakehouse tables and files. A "database" connection exists only when an Iceberg
  catalog is backed by one (a SQL/REST/Glue catalog), configured in `~/.pyiceberg.yaml` above.

The **Connections** page (`/environment`) reports, read-only, *what is configured* — installed
adapters, whether AWS credentials are detected (and from where), the region, whether `httpfs`
is loadable, and the catalogs found in `~/.pyiceberg.yaml`. It shows only that something is
set, **never a secret value** — there is no place in the UI to enter or store credentials, by
design.

</details>

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Identical — no differences |
| `1` | Differences found |
| `2` | Error — comparison not possible (missing key, NULL in a key column, unreadable input, duplicate keys, …) |

## Non-goals

`lake-sift` does one thing — diff. It is intentionally **not** a catalog or
version-control system (lakeFS, Nessie), a table-maintenance/optimization tool,
a transformation framework (dbt, SQLMesh), or a monitoring/observability
platform.

## Project layout

```
lake-sift/
├── src/lakesift/
│   ├── core.py          # exact comparison (DuckDB SQL generation/execution)
│   ├── engine/          # bucket scan: checksums per side, in SQL (also inside a database) or by the
│   │                    #   Rust core
│   ├── rules.py         # when two values are equal, shared by both engines
│   ├── explain.py       # possible causes of the differences
│   ├── preview.py       # metadata-only blast-radius preview (reads no data)
│   ├── result.py        # DiffResult, CellChange, SchemaChange
│   ├── sources/         # input adapters (parquet, iceberg, delta, postgres, redshift, databricks,
│   │                    #   sql schema prediction)
│   ├── render/          # terminal and Markdown reports
│   ├── web/             # optional web UI (FastAPI) — run-history dashboard
│   └── cli.py           # typer CLI
├── rust/                # Rust core (optional): row fingerprints from Arrow batches
├── tests/
├── bench/               # reproducible benchmark scripts and raw results
└── docs/
    └── assets/          # README images and the scripts that draw them
```

## Contributing

Issues and pull requests are welcome. To set up a development environment:

```bash
pip install -e ".[dev]"
pytest
```

Please keep changes focused and aligned with the project's scope — `lake-sift`
does one thing: diff.

Contributions you submit are licensed under Apache 2.0, per section 5 of the
license — no separate CLA is required.

## License

Licensed under the [Apache License, Version 2.0](https://github.com/JeonDaehong/lake-sift/blob/main/LICENSE) © 2026 JeonDaehong.
See [NOTICE](https://github.com/JeonDaehong/lake-sift/blob/main/NOTICE) for attribution notices.

```
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
```
