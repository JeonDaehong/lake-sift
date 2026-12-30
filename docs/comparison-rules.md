# Comparison rules

These rules hold for keys and values, for both engines and for every source. They are defined in
[`rules.py`](../src/lakesift/rules.py).

## Keys

- A `NULL` in a key column is an error (exit 2), since it cannot identify a row.
- Duplicate keys are an error unless `--allow-duplicates` is given. Rows of a repeated key are then
  compared as a multiset: a surplus row is reported as removed or added, never as a changed cell.
- Key columns whose types differ in kind, such as text and integer, are refused.

## Values

- `NULL` equals `NULL`, `NaN` equals `NaN`, and `-0.0` equals `0.0`, also inside LIST, STRUCT and MAP
  values. An empty string is not `NULL`.
- Text is compared code point by code point. The NFC and NFD spellings of a word differ.
- Different numeric or temporal types are equal only when each value converts to the other type and
  back unchanged. `2^53 + 1` does not equal the double `2^53`. A decimal equals a double when the
  double is the nearest one to it and rounds back to it at the decimal's scale, so `0.1` equals
  `0.1`. A `DATE` equals a `TIMESTAMP` at midnight.
- Value columns whose types differ in kind are compared as text.

## Time

- The session time zone is UTC on every machine. A timestamp without a zone is read as UTC.
- Timestamps with a zone and nanoseconds are compared as UTC `TIMESTAMP_NS`. They can be read
  exactly only from local Parquet files, so remote ones are refused (exit 2).
- Nanosecond values print in full, as text.
- A changed date before 1582-10-15 whose two values are apart by exactly the Julian/Gregorian gap
  carries the note `possible Julian/Gregorian calendar shift`. It still counts as changed.

## Tolerance

`--tolerance` applies to scalar numeric columns.

- Integers and decimals are subtracted exactly, in `DECIMAL(38, s)` with `s` the larger scale of the
  two.
- An integer or decimal against a float is within tolerance when the exact difference of the stored
  values is at most the tolerance. `2^53 + 1` is within `1` of the double `2^53`, not within `0.5`.
- Two floats are subtracted as doubles.
- `NaN` and infinities are never within tolerance of another value.
- Values too large for `DECIMAL(38, s)`, and scales above 36, count only when exactly equal.

`--tolerance` and `--ignore-case` do not apply inside LIST, STRUCT or MAP columns.

## Comparing a copy

These options are for two tables that should hold the same data but are not stored alike:

```bash
# The lake copy keeps every version of a row, with a log position and a deletion flag
lake-sift postgres:sales.orders delta:s3://lake/cdc/orders -k order_id \
  --latest-by commit_ts,lsn --deleted-flag is_deleted \
  --changed-after updated_at=2026-01-31T09:00:00Z \
  --rename cust_no=customer_id --json-columns attributes --exclude '_etl_*'
```

| Option | What it does |
|---|---|
| `--rename OLD=NEW` | Compares the left side's `OLD` with the right side's `NEW`. Every other option uses `NEW`. Repeatable. |
| `--exclude 'PATTERN'` | `*`, `?` and `[...]` match column names, case-sensitively, but never a key column. |
| `--json-columns COLS` | Text columns that hold JSON. Key order and whitespace are ignored. Array order counts, and numbers and escapes are compared as written (`1` is not `1.0`). Text that is not JSON, or is nested deeper than 200, is compared as text. PostgreSQL `json` and `jsonb` can be compared this way. |
| `--latest-by COLS` | Of the rows with the same key, compares only the one with the highest value. Several columns are compared in order. |
| `--deleted-flag COL` | Leaves out rows marked as deleted: a boolean, 0/1, or the text `true`/`false`. `NULL` is not deleted. Applied after `--latest-by`. |
| `--changed-after COL=TIME` | Sets aside keys whose row on the left (the source) changed after `TIME`, on both sides, and lists them apart when they differ. `TIME` is UTC unless it has an offset. A row deleted from the source still shows as added. |

`--latest-by` and `--deleted-flag` apply to each side that has the column. If only one side has it,
that is not a schema change. Any other column that only one side has is one, also when excluded.

What the options leave out or count as equal, `--tolerance` and `--ignore-case` included, is always
reported. The JSON has it under `"left_out"` and `"changed_after"`:

```text
= no differences in what was compared
  left out or counted as equal by options:
    --latest-by: 1,204 rows on the right replaced by a later one
    --deleted-flag: 31 rows on the right marked as deleted
    --json-columns: 88 differing cells counted as equal: attributes (88)
```

These are errors (exit 2):

- the options left out every row of both sides;
- `--latest-by` finds two rows of a key with the same highest value, or a `NULL` among several rows
  of a key. Add a column that orders them, such as a log sequence number;
- an option names a column that is missing, in the key, or used by another option; a pattern matches
  nothing; the flag column holds another value. (An `--exclude` name that neither side has is only
  reported.)
- `--changed-after` with `--allow-duplicates`, or any of these options with `--schema-only` or
  `--preview`.

A database side is read whole when one of these options changes its rows or column names. With
`--allow-duplicates`, rows of a repeated key are compared without `--json-columns`, `--tolerance`
and `--ignore-case`.

## Possible explanations

When differences fit a common cause, the report says so and counts how many fit:

```text
  possible explanations (still counted as differences):
    s: possible truncation to 5 characters on the right: 40 of 40 changed cells
    t: possible time zone shift of +9h (right minus left): 30 of 30 changed cells, starting at a certain value (10 earlier rows on the left without it)
```

An explanation does not change the result. It is only a possibility: a real change can fit a pattern
by chance.

| Pattern | Named when |
|---|---|
| constant time offset | At least two changed cells, and a tenth of the column's, are apart by the same multiple of 15 minutes up to 14 hours, or by one day in a `DATE` column. Other offsets need three cells and half of the changed ones. Up to three per column. |
| offset that starts or ends somewhere | At least 90% of the rows between the first and last shifted value have it, and there are rows before or after them. |
| cut text | One side is the beginning of the other, and at least two cut values, and a tenth of the changed cells, have the same length in characters or UTF-8 bytes. |
| trailing whitespace, case, or both | The values are equal without them. |
| lost decimals | One side is the other cut off or rounded at fewer decimal places, in at least a tenth of the changed cells. |
| `NULL` against an empty string | One side is `NULL` and the other `''`. The line does tell that those cells are empty. |
| keys | A removed text key equals an added one without case and trailing whitespace. There is also a warning when it equals another key of its own side that way. |

The lines contain counts, offsets and lengths, not values. Where an offset starts is a value, so it
needs `--show-values`. With `--engine bucket` a database side keeps the rows of matching buckets, so
keys that collide with a matched key are not looked for there, nor, between two databases, where an
offset starts. The report says so, and `--engine sql` finds them.

The JSON has all this under `"explanations"`. Its `"status"` is `done`, `off` or `failed`; a failure
does not affect the comparison. Working them out reads every changed cell once more
([cost](benchmarks.md#explanations)). `--no-explain` turns them off.
