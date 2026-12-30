# How it works

One comparison takes four steps:

1. Fix what is read: one snapshot, version or transaction per side.
2. When a side is a database, compute checksums of the rows on both sides, in buckets by key, and
   find the buckets that differ.
3. Compare exactly in DuckDB, joining by key: the rows of the differing buckets, or every row when
   step 2 was skipped.
4. Look for [possible explanations](comparison-rules.md#possible-explanations) and write the report.

## Engines

`--engine sql` compares every row in DuckDB. `--engine bucket` does step 2 first, with one scan per
side, and then compares only the rows of the buckets whose checksums differ. If more than 30% of the
buckets differ, it compares every row. `auto`, the default, is `bucket` when a side is a database
and `sql` otherwise.

Both engines give the same report and exit code. Tests compare them on random tables. The bucket
engine can miss a difference only when 64-bit row hashes collide. For hashes that behave as random
the chance is at most 2^-63 per matching bucket. That is an estimate for ordinary data, not a
guarantee against data built to collide: the hashes are not used as cryptographic ones.
`--engine sql` has no such case.

`TIME`, `INTERVAL`, LIST, STRUCT and MAP columns, and pairs compared as text, have no checksum. A
comparison with such a column uses the SQL engine alone.

The JSON's `"engine"` field, and one line on stderr, say which engine ran and why. For the bucket
engine the field also has the bucket counts and the `collision_bound`.

## Rust core

Against a database, both sides must compute the same checksum: the md5 of each row's text. The
module `lakesift._rust` does this for the file side. DuckDB reads the rows and passes them on as
Arrow batches. Without the module DuckDB computes the same numbers in SQL, more slowly
([measured](benchmarks.md#rust-core)). Two files are never compared with it.

The `"engine"` field says who computed each side (`"fingerprint_by"`) and why the Rust core was not
used where it could have been (`"rust_core"`). `LAKESIFT_RUST=0` turns it off. An error inside it
ends the run with exit 2.

## Memory

DuckDB may use 2 GB by default (`--memory-limit`). Beyond that it writes to temporary files. Python,
Arrow and the table libraries need memory on top of the limit.

Temporary files go to the system's temp directory; set `TMPDIR`, or `TEMP` on Windows, to use
another disk. Each run has its own `lake-sift-spill-…` directory and removes it at the end, also
after an error or Ctrl+C. A run that is killed leaves it behind, with table data in it. Delete it
once that run is gone.

Every thread also needs memory that cannot go to disk. When DuckDB runs out, the comparison starts
over with half the threads, down to one. If one is not enough, or if a side is a database (which
would be read twice), it is an error (exit 2) and a higher limit is needed. A few hundred MB is too
little for some tables with long text.

## Inputs that change during a run

lake-sift records the version of each input before reading and checks it again after the report:

| Input | Read | Checked by |
|---|---|---|
| local Parquet | by every query | size and modification time of each file |
| remote Parquet | once, into DuckDB | size and last-modified time of each file, to the second |
| Iceberg through PyIceberg | once | snapshot id |
| Iceberg files [read by DuckDB](iceberg-delta.md#how-iceberg-files-are-read) | by every query | snapshot id, and size and modification time of each file |
| Delta | once | version loaded first |
| PostgreSQL | in one transaction | its snapshot; later writes are not seen |
| Redshift (not yet verified) | in one transaction | its snapshot; later writes are not seen |
| Databricks (not yet verified) | by every query | the Delta version named in every query |

A changed input is an error (exit 2), also when the JSON has already been written. The JSON ends
with an `"inputs"` field whose `"status"` is `unchanged`, `changed` or `unchecked`. When an input
could not be checked and is read by every query, that is an error too. When it is read once, stderr
names it and the exit code stays.

A remote file rewritten within the same second at the same size is not noticed. It was read once, so
the comparison still saw a single version of it.
