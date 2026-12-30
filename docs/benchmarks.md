# Benchmarks

All data is generated. Results from different sections come from different machines and versions and
cannot be compared with each other.

## Rows on one desktop PC (0.6.1)

Two Parquet files, 5 columns, 0.1% of `amount` changed. Wall time of the whole command, start-up
included; median of 3 runs.

| Rows per side | Time | Peak memory |
|---|---:|---:|
| 100,000 | 0.62 s | 96 MB |
| 1,000,000 | 1.15 s | 253 MB |
| 3,000,000 | 2.17 s | 618 MB |
| 10,000,000 | 6.50 s | 1,924 MB |
| 1,000,000, Parquet against Delta | 1.27 s | 313 MB |

`--preview` of the last append (500,000 rows) to a 5,000,000-row Iceberg table took 96 ms after
imports and read 733 KB of 23.9 MB.

AMD Ryzen 5 5600X, 32 GB RAM, NVMe SSD, Windows 11, Python 3.10.11, DuckDB 1.5.6, PyArrow 25.0.1,
lake-sift 0.6.1 at commit `677f9d6`, 2026-12-22. Script:
[`measure_local.py`](assets/scripts/measure_local.py). Results:
[`local-measurements.json`](assets/data/local-measurements.json). The test count on the README card
is from commit `7dd031f`, 2026-12-23.

## Two PostgreSQL tables: the baseline before 0.7

Two tables of 10M rows and 7 columns, compared by other tools. lake-sift 0.6.0 could not read
PostgreSQL, so it read a Parquet export of the same data. lake-sift reads PostgreSQL since
0.7, but has not been measured on this setup.

| Time · peak client memory | reladiff 0.6.0, 8 threads | Pull both into DuckDB and join | lake-sift 0.6.0 | lake-sift 0.7 or later |
|---|---:|---:|---:|---:|
| Identical | 11.2 s · 32 MB | 2.3 s · 1,649 MB | n/a | not measured |
| 20 keys differ | 15.1 s · 55 MB | 2.3 s · 1,650 MB | n/a | not measured |
| 1% differ, scattered | 44.9 s · 248 MB | 2.4 s · 1,668 MB | 5.5 s · 3,839 MB (Parquet) | not measured |
<!-- new-engine: fill the last column from bench results with tool = "lake-sift-engine", then re-run docs/assets/scripts/make_charts.py -->

Pulling everything was fastest, with the server and the client on one machine and no network between
them. Over a network it has to move about 2.26 GB, roughly 18 s at 1 Gbps (calculated, not measured).
reladiff sent 208 rows to the client when the tables were identical.

PostgreSQL 16, EC2 `m7i.2xlarge` (8 vCPU, 32 GB), 2026-12-22, one run each. Scripts, raw results and
accuracy checks are in [`bench/reladiff_baseline`](../bench/reladiff_baseline/README.md).

## Parquet against PostgreSQL (0.7)

10M equal rows of 6 columns, PostgreSQL 16 with default settings on the same machine
(`c6id.4xlarge`, 16 vCPU, 2026-12-29):

| Key | default engine | `--engine sql` |
|---|---:|---:|
| `bigint` primary key | 8.5 s | 17.7 s |
| `bigint`, no index | 9.8 to 10.4 s | 18.2 s |
| `bigint` and `text`, no index | 17.7 s | 18.5 s |

### Rust core

Checksums of the file side alone, 2 GB memory limit, DuckDB 2.0.1, same machine type:

| Parquet file | Cores | DuckDB SQL | Rust core |
|---|---:|---:|---:|
| 10M rows, 6 columns | 2 | 7.8 s | 2.9 s |
| | 4 | 4.0 s | 1.4 s |
| 5M rows, 24 columns | 2 | 15.7 s | 3.9 s |
| | 4 | 8.0 s | 2.0 s |

The database is usually the slower side, so the whole comparison gains less: 8.5 s with the Rust core
and 9.1 s without it for the primary key case above.

## Large Iceberg and Delta tables (0.7)

0.6 loaded a table whole into memory. 0.7 reads it in batches into DuckDB, which writes to disk past
`--memory-limit`. Peak memory and time for 20M rows per side, 6 columns:

| | 0.6 way, 2 GB | 0.7, 2 GB | 0.6 way, 500 MB | 0.7, 500 MB |
|---|---|---|---|---|
| Iceberg v2, same snapshot | 5,631 MB · 2.3 s | 2,229 MB · 2.7 s | 4,205 MB · 4.0 s | 733 MB · 4.4 s |
| Iceberg v2, 1% deleted (position deletes) | 6,528 MB · 4.5 s | 2,900 MB · 6.2 s | 5,179 MB · 6.1 s | 1,466 MB · 8.1 s |
| Iceberg v3, 1% deleted (deletion vectors) | 6,614 MB · 4.5 s | 2,830 MB · 6.3 s | 5,136 MB · 6.2 s | 1,382 MB · 8.1 s |
| Delta, same version | 5,027 MB · 2.4 s | 3,385 MB · 4.0 s | 3,592 MB · 4.1 s | 1,586 MB · 5.2 s |
| Delta, 1% deleted (files rewritten) | 4,913 MB · 2.4 s | 3,324 MB · 4.0 s | 3,445 MB · 4.0 s | 1,540 MB · 5.1 s |
| Delta, 1% deleted (deletion vectors) | error | 3,076 MB · 4.6 s | error | 1,281 MB · 6.0 s |

EC2 `m7i.4xlarge` (16 vCPU, 64 GB), Ubuntu 24.04, Python 3.11, DuckDB 2.0.1, PyArrow 27.0.0,
PyIceberg 0.12.0, deltalake 1.7.0, 2026-12-28; the Iceberg rows 2026-12-29. Tables written by Spark
3.5, 8 data files. `diff()` with counts, median of 3 processes. "0.6 way" is commit `92a8658`.

### Iceberg files read by DuckDB

[When DuckDB can read the files itself](iceberg-delta.md#how-iceberg-files-are-read), compared with
reading them through PyIceberg. Per side, 2 GB limit, DuckDB 1.5.6, same machine type, local disk,
faster of 2 runs, 2026-12-29:

| Table | Through PyIceberg | By DuckDB |
|---|---|---|
| 10M rows × 6 columns, 4 files | 1.6 s · 3.2 GB | 1.1 s · 1.6 GB |
| 10M rows × 6 columns, 200 files | 3.3 s · 2.6 GB | 1.7 s · 1.5 GB |
| 5M rows × 24 columns, 4 files | 2.7 s · 4.1 GB | 1.5 s · 2.2 GB |
| 20M rows, 128-character text, 8 files | 6.8 s · 4.2 GB | 3.7 s · 2.8 GB |
| 1M rows in 1,000 files | 4.3 s · 0.4 GB | 1.7 s · 0.4 GB |

With a limit far below the table's size it can be slower on DuckDB 2.0: the text table at 300 MB took
44 s instead of 25 s on 2.0.1, with 0.7 GB instead of 1.6 GB of memory.

## Explanations

Cost of the [possible explanations](comparison-rules.md#possible-explanations) on 5M rows
(`m7i.4xlarge`, local Parquet, SQL engine, median of 3, DuckDB 1.5.6 / 2.0.1):

| Differences | Comparison | Explanations |
|---|---|---|
| 15,000 cells in three columns | 0.4 s / 0.4 s | 0.2 s / 0.2 s |
| all 15M cells of three columns | 0.4 s / 0.4 s | 1.3 s / 1.1 s |
| all 5M text keys | 0.4 s / 0.4 s | 2.4 s / 2.4 s |

Peak memory was at most 1 GB higher.
