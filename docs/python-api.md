# Python API

```python
from lakesift import diff, ParquetSource

with diff(ParquetSource("a.parquet"), ParquetSource("b.parquet"), key=["id"],
          exclude=["updated_at"]) as result:
    result.is_empty()      # True when there is no difference
    result.summary()       # {"added": 1, "removed": 1, "changed": 1, "changed_cells": 1, "schema_changes": 0}
    result.schema_changes  # list of SchemaChange
    result.added           # iterator of rows only on the right
    result.removed         # iterator of rows only on the left
    result.changed_cells   # iterator of CellChange(key, column, old, new)
    result.to_json()       # values masked; show_values=True includes them
```

The result holds a DuckDB connection, so use it in a `with` block or call `close()`. `added`,
`removed` and `changed_cells` are read from it as you iterate, with real values. Each access starts a
new iterator. `diff()` does not raise when an [input changed](how-it-works.md#inputs-that-change-during-a-run)
during the run; call `result.check_inputs()` after reading the result.

The [command-line options](usage.md#options) are keyword arguments: `columns`, `tolerance`,
`ignore_case`, `allow_duplicates`, `memory_limit`, `engine`, `explain`, `rename`, `json_columns`,
`latest_by`, `deleted_flag`, `changed_after` and `allow_unverified_masking`. With the last one,
`result.not_verified` lists what was stated by you and not verified.

Two more are for Python: `threads` limits the threads DuckDB uses, and `group_by="order_date"` fills
`result.groups` with the [row counts per day or value](batch.md#row-counts-per-day-or-value).
`result.row_counts()` gives the rows compared on each side.

## Sources

```python
from lakesift import DeltaSource, IcebergSource, ParquetSource, PostgresSource

ParquetSource("exports/*.parquet")
IcebergSource.from_catalog("prod", "sales.orders", ref="staging", row_filter="region = 'EU'")
IcebergSource.from_catalog("prod", "sales.orders", parent=True)   # same as @^
DeltaSource("/data/sales", version=12, columns=["order_id", "amount"])
PostgresSource("orders", schema="sales", service="old")
```

`IcebergSource` and `DeltaSource` also accept a table that is already loaded, and `DeltaSource`
accepts filters and storage options. So do `RedshiftSource`, [tested by hand](sources.md#redshift-and-databricks),
and `DatabricksSource`, not yet verified.

## Audit

`audit()` compares an Iceberg table before and after a block of code:

```python
from lakesift import audit

with audit(table, key=["order_id"]) as a:
    run_nightly_backfill(table)

print(a.result.summary())
a.close()
```

It notes the snapshot id on entry and exit, so it also covers jobs that commit several snapshots.
Commits by other writers in the same period are included. If the block raises, no diff is made and the
exception propagates. Other keyword arguments go to `diff()`.

## Schema diff

`schema_diff(left, right)` is `--schema-only`. `SqlSchemaSource` is the `sql:` operand:

```python
from lakesift import IcebergSource, SqlSchemaSource, schema_diff

orders = IcebergSource.from_catalog("prod", "sales.orders")
predicted = SqlSchemaSource("SELECT id, CAST(amount AS DOUBLE) AS amount FROM orders",
                            upstreams={"orders": orders})
with schema_diff(orders, predicted) as result:      # compare_types=False ignores types
    for change in result.schema_changes:
        print(change.kind, change.column)
```

## Preview

`preview()` is [`--preview`](iceberg-delta.md#preview). Its result needs no closing.

```python
from lakesift import IcebergSource, preview

p = preview(IcebergSource.from_catalog("prod", "sales.orders", ref="main"),
            IcebergSource.from_catalog("prod", "sales.orders", ref="staging"),
            key=["order_id"])
p.is_empty()          # True: provably identical
p.is_pure_append()    # True: no existing row was modified
p.rows_to_scan        # what a full diff would have to read
p.scan_fraction       # the same as a share, 0.0 to 1.0
p.max_changed_rows    # upper bound
p.partitions_touched  # [{"dt": "2026-07-15"}, ...]
p.to_dict()
```
