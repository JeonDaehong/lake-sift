# Comparing many tables: `lake-sift batch`

One command compares a list of table pairs and reports on one page which tables are equal, which
differ and which could not be checked.

```bash
lake-sift batch tables.ini
```

```text
5 tables: 2 equal, 2 different, 1 not checked

not checked
  customers    error: IO Error: No files found that match the pattern "b/customers.parquet"

different
  order_items  +0 -3 ~12
  payments     +0 -0 ~0, 1 schema change

equal
  orders       10,000 rows
  refunds      0 rows on both sides (allowed)
```

`+0 -3 ~12` is added, removed and changed rows. Progress goes to stderr, the report to stdout.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Every table of the list was checked and is equal |
| 1 | Every table was checked and at least one differs |
| 2 | At least one table was not checked, whatever the others are; or the list is wrong, and nothing was compared |

Every table starts as "not checked: not run". Only a complete result makes it equal or different.
An error, a crash, too little memory, a timeout or Ctrl-C leaves it "not checked" with the reason,
and so does an input that changed while it was compared, whatever the result was. The other tables
are still compared; after Ctrl-C or SIGTERM the rest is "not run".

**0 rows on both sides** is "not checked": two empty tables are equal, but they are also what a load
that never ran leaves behind. Say `allow-empty = yes` for a table that may be empty, or
`--allow-empty` for every table that does not say `allow-empty = no`. When options such as
`deleted-flag` or `changed-after` left out every row, the table is "not checked" in any case, and the
reason names the option. 0 rows on one side only is a difference. Comparing a single pair
(`lake-sift LEFT RIGHT`) is not affected: two empty tables are equal there.

## The list

```ini
[defaults]
left = postgres:old/public.{name}
right = iceberg:lake/sales.{name}
key = id
exclude = loaded_at

[orders]

[order_items]
key = order_id, line_no

[customers]
right = delta:/lake/customers_v2
tolerance = 0.01
rename = cust_nm=customer_name

[refunds]
allow-empty = yes
```

One `[section]` is one table. `[defaults]` holds the values every table gets; a table's own value
wins. `{name}` stands for the name in the brackets, in any value. The file is an INI file, UTF-8.

| Option | Value |
|---|---|
| `left`, `right` | A source as on the command line: a Parquet path, `iceberg:`, `delta:`, `postgres:`, `redshift:`, `databricks:`. Required |
| `key` | Columns, separated by commas. Required |
| `exclude`, `columns`, `json-columns`, `latest-by` | Columns, separated by commas |
| `rename` | `OLD=NEW`, separated by commas |
| `deleted-flag` | One column |
| `changed-after` | `COLUMN=TIME` |
| `tolerance` | A number |
| `engine` | `auto`, `sql` or `bucket` |
| `allow-duplicates`, `ignore-case`, `explain` | `yes` or `no` |
| `allow-empty` | `yes` or `no`, see above |

They mean what the options of the same name mean for a single pair. `explain = no` saves a second
read of the changed cells.

- An empty value in a table (`exclude =`) drops the default for that table.
- A line that starts with `#` or `;` is a comment. After a value, `#` is part of the value.
- An indented line continues the value above it, for long lists of columns.
- Passwords do not belong in the file. Connections come from the environment and the usual
  configuration files, as for a single pair.

The whole file is checked first. With any mistake in it nothing is compared, every mistake is
listed, and the exit code is 2: an unknown option, a table without a key, a table that is there twice,
`[DEFAULT]` instead of `[defaults]`, an indented line that looks like an option or a section, a table
whose left and right are the same, and two tables that compare the same left and right (most often a
default without `{name}`). Only the spelling of the sources is compared, so two names or links for one
table are not noticed.

## Memory, connections and time

| Option | Default | |
|---|---|---|
| `--jobs N` | 4 | Tables compared at the same time |
| `--memory-limit SIZE` | 2GB | The engine's memory for **all** tables together. It is split evenly between the tables that run at the same time |
| `--max-connections N` | 8 | Database connections open at the same time. A table takes one for each side that is a database |
| `--timeout SECONDS` | none | For one table. After that it is stopped and "not checked" |

Each table runs in a process of its own and gets its share of the memory and of the CPU threads. When
the shares would be below 500 MB, fewer tables run at the same time, and the report says so. As for a
single pair, the limit is the engine's: Python and the file readers need some memory on top, here once
per process.

A timeout or an interrupt closes the connections. Whether a database then stops a query it is still
running is up to the database.

## Reports

`--markdown` writes the page for a pull request or a job summary. `--json` writes everything known
about each table:

```json
{
  "lake_sift": "...", "exit_code": 2, "values": "masked",
  "summary": {"tables": 5, "equal": 2, "different": 2, "not_checked": 1},
  "jobs": 4, "memory_per_table": 500000000, "notes": [],
  "tables": [{
    "name": "order_items", "status": "different", "reason": null,
    "left": "...", "right": "...", "key": ["order_id", "line_no"], "seconds": 1.2,
    "rows": {"left": 5003, "right": 5000},
    "summary": {"added": 0, "removed": 3, "changed": 12, "changed_cells": 12, "schema_changes": 0},
    "changed_by_column": [{"column": "price", "count": 12}],
    "schema_changes": [], "explanations": {}, "left_out": [], "engine": {}, "inputs": {}, "notes": []
  }]
}
```

`status` is `equal`, `different` or `not_checked`. Reports hold names, counts and reasons, no rows and
no cell values; to see the rows of one table, compare that pair by itself. In sources and messages, the
user, the password and the query of a URL are masked.

What options left out or counted as equal is written below the table it belongs to, also when the table
is equal.
