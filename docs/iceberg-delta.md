# Iceberg and Delta

## Iceberg

```text
iceberg:<catalog>/<namespace>.<table>[@<snapshot-or-ref>[^]]
```

After `@`, an integer is a snapshot id and anything else a branch or tag. Without it, the current
snapshot is read. The catalog is configured [in PyIceberg](sources.md#credentials).

```bash
lake-sift "iceberg:prod/sales.orders@1001" "iceberg:prod/sales.orders@1042" -k order_id
lake-sift export.parquet "iceberg:prod/sales.orders@1042" -k order_id
```

The metadata is loaded once, so a commit made during the comparison is not seen. Position delete
files and deletion vectors are applied. A snapshot with equality delete files is an error (exit 2),
because PyIceberg cannot apply them; compact the table first.

### What did the last commit change?

`^` means the parent of a snapshot, so this compares the table before and after its last commit:

```bash
lake-sift "iceberg:prod/sales.orders@^" "iceberg:prod/sales.orders" -k order_id
```

`@1042^` and `@main^` work too. `^` steps back one snapshot. Some writers commit one change as two
(PyIceberg's `overwrite` writes a delete and then an append), and `^` then covers only the second. In
that case note the snapshot ids before and after the job, or use [`audit()`](python-api.md#audit) in
Python.

### Check a branch before publishing

Write to a staging branch, compare it with `main`, and merge only if the diff is what you expect:

```bash
lake-sift "iceberg:prod/sales.orders@main" "iceberg:prod/sales.orders@staging" -k order_id \
  || echo "staging differs from main"
```

### How Iceberg files are read

PyIceberg lists the files of the snapshot. DuckDB then reads them itself, without a copy, if

- the table and its files are Parquet on a local disk, without delete files;
- every file has exactly the current columns: same field ids, names, types and order;
- all columns are boolean, int, long, float, double, decimal, date, timestamp, timestamptz, string or
  binary, and no `row_filter` is given.

Any other table is read through PyIceberg, one data file at a time, and copied into DuckDB. The
result is the same, but it [takes longer](benchmarks.md#iceberg-files-read-by-duckdb). The JSON's
`"engine"` field says which way each side was read and why.

## Preview

`--preview` tells how much a diff of two Iceberg snapshots would have to read, and what can be known
without reading it. It uses table metadata only.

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

Data files are immutable and snapshots share them. A file that is in both snapshots holds the same
rows on both sides, so only the other files can contain differences. With `--key`, the key ranges in
the manifests narrow this further: a file whose range overlaps no file of the other side has only
added or removed rows.

| Statement | Status |
|---|---|
| No file differs, so the sides are identical | proven (exit 0) |
| Key ranges do not overlap, so no existing row was modified | proven |
| `provably added`, `provably removed` | lower bounds |
| `may have changed: at most N` | upper bound |
| Files differ, so values differ | not implied; a compaction rewrites files without changing values |

Details:

- A delete file is part of a data file's identity. A shared data file with other deletes counts as
  different, and adds only to the upper bound.
- The key-range proofs need files that record no `NULL` in the key, and no `NaN` for a float key.
  PyIceberg's writer does not record NaN counts, so a float key proves nothing there. The key must
  have the same type on both sides.
- A source with a `row_filter` is refused (exit 2), since the manifests count whole files.
- Both sides must be Iceberg. There is no preview for Delta or databases.

## Delta

```text
delta:<path-or-uri>[@<version>]
```

The path is a local directory or a URI that delta-rs understands (`s3://`, `abfs://`, ...).

```bash
lake-sift "delta:/data/sales@11" "delta:/data/sales@12" -k order_id
lake-sift export.parquet "delta:s3://lake/sales" -k order_id
```

The version is fixed when the table is loaded, so a commit made during the comparison is not seen.
Deletion vectors and column mapping are applied by delta-rs's query engine; `filters` in the Python
API do not work for such tables. A table feature that delta-rs cannot read, such as type widening in
deltalake 1.7, is an error (exit 2).
