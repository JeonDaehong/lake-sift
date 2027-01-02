# Limitations

- **A key is required.** There is no guessing of keys, and without a usable one there is no
  comparison.
- **You write the list of tables.** [`lake-sift batch`](batch.md) compares many pairs in one run, but
  it does not find or pair tables by itself. Database tables are always compared again, also with
  `--resume`.
- **Few databases.** PostgreSQL works. Redshift was [tested by hand](sources.md#redshift-and-databricks),
  Databricks is not yet verified. There is no connector for MySQL, Snowflake
  or others; export to Parquet first.
- **One machine.** Large tables [spill to disk](how-it-works.md#memory), which takes longer: about
  1.1 to 1.7 times as long for [Iceberg and Delta tables](benchmarks.md#large-iceberg-and-delta-tables-07)
  as loading them whole, as 0.6 did.
- **Many small Parquet files on DuckDB 1.5 are slow.** A glob of 1,000 files of 1,000 rows takes 1.4
  to 4 times as long as with 0.6 (0.5 s on 1.5.6, 1.6 s on 1.5.0).
- **Data that is still changing** shows rows written in between as differences.
  [Pin a version](sources.md#pin-a-version). For a copy that lags behind,
  [`--changed-after`](comparison-rules.md#comparing-a-copy) sets recent rows aside, but it does not
  cover rows deleted from the source and does not check anything again later.
- **`--preview` is for Iceberg only.**
- **Only diffs.** No scheduling, monitoring, data-quality rules, table maintenance or transformations.

## Planned

None of this exists yet.

- More PostgreSQL types: `numeric` without a declared precision, `interval`, arrays, enums.
- For many tables: finding the pairs, and guessing keys and verifying them.
- Checking reported rows again, so that rows still being replicated are not listed as differences.
- Tests of Redshift and Databricks against the real services.
- Metadata skipping for Delta.

## Other tools

From their own documentation, December 2026.

| | Compares | Files and lakehouse tables, row by row | Many tables per run | Runs on |
|---|---|---|---|---|
| lake-sift | files, lakehouse tables and PostgreSQL, mixed | yes | yes, [from a list](batch.md) | one machine |
| [reladiff](https://github.com/erezsh/reladiff) | two database tables | no | no | one machine, hashing in the database |
| [data-validation-tool](https://github.com/GoogleCloudPlatform/professional-services-data-validator) | databases through Ibis | no | yes | one machine |
| [Lakebridge Reconcile](https://github.com/databrickslabs/lakebridge) | a source against Databricks | Delta, as the target | yes | Databricks |
| [datacompy](https://github.com/capitalone/datacompy) | dataframes you loaded | you load them | no | Pandas, Polars, Spark |
| [SQLMesh `table_diff`](https://sqlmesh.readthedocs.io/en/stable/guides/tablediff/) | two tables in one engine | what that engine can query | yes, by model | a SQLMesh project |

When both sides are databases, a database tool covers more of them.
