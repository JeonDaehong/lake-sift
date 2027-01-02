# Sources

| Source | Operand | Extra | Status |
|---|---|---|---|
| Parquet | path, glob or directory; local, `s3://`, `gs://`, `https://` | none | supported |
| [Iceberg](iceberg-delta.md#iceberg) | `iceberg:<catalog>/<namespace>.<table>[@<snapshot-or-ref>[^]]` | `iceberg` | supported |
| [Delta](iceberg-delta.md#delta) | `delta:<path-or-uri>[@<version>]` | `delta` | supported |
| [PostgreSQL](#postgresql) 14 or newer | `postgres:[<service>/][<schema>.]<table>` | `postgres` | supported |
| [Redshift](#redshift-and-databricks) | `redshift:[<service>/][<schema>.]<table>` | `redshift` | tested by hand |
| [Databricks](#redshift-and-databricks) | `databricks:[<profile>/]<catalog>.<schema>.<table>[@<version>]` | `databricks` | not yet verified |

## Pin a version

A result is repeatable only when both sides are fixed: a file nobody rewrites, an Iceberg snapshot
id, or a Delta version. A branch such as `@main` moves with every commit, and rows written in between
show up as differences. In CI, record the snapshot id or version and compare that.

## Credentials

lake-sift has no credential settings of its own. Each source uses the usual configuration of its
ecosystem:

- **Iceberg:** [`~/.pyiceberg.yaml`](https://py.iceberg.apache.org/configuration/) or
  `PYICEBERG_CATALOG__*` environment variables. The catalog name in the operand is a name in that
  file:

  ```yaml
  catalog:
    prod:                       # iceberg:prod/<namespace>.<table>
      type: rest
      uri: https://catalog.example.com
      warehouse: s3://my-bucket/warehouse
  ```

- **S3, for Parquet and Delta:** the `AWS_*` environment variables, a profile in
  `~/.aws/credentials`, or an instance role. Remote Parquet is read through DuckDB's `httpfs`
  extension, which is loaded when needed.
- **Databases:** see below. An operand that looks like a connection string is refused, so a password
  is never typed on a command line, and none is printed.

## PostgreSQL

A table or view. The schema defaults to `public`. As in SQL, a bare name is folded to lower case and
a double-quoted one is kept (`'postgres:sales."OrderLines"'`).

```bash
export PGHOST=db.internal PGDATABASE=shop PGUSER=reader   # password: ~/.pgpass or PGPASSWORD
lake-sift postgres:sales.orders "delta:s3://lake/sales/orders" -k order_id

# Two servers, by their entries in pg_service.conf
lake-sift postgres:old/sales.orders postgres:new/sales.orders -k order_id
```

The connection comes from libpq's own places: the `PG*` variables, `pg_service.conf` and `.pgpass`.
The database encoding must be UTF8. Tested on PostgreSQL 14, 16 and 17.

### Reading

The checksums are computed inside PostgreSQL, and only the rows of buckets that differ are read into
lake-sift ([how](how-it-works.md#engines)). All of this happens in one `REPEATABLE READ READ ONLY`
transaction, so it sees one snapshot. Two tables on the same server share one. A file or lakehouse
table on the other side is not at the same point in time as the database.

The user needs `SELECT` on the table and `USAGE` on its schema. lake-sift sends only `SELECT`, `SET`,
`SHOW`, `BEGIN`, `ROLLBACK` and `LOCK TABLE ... IN ACCESS SHARE MODE`. That lock is the weakest one.
It keeps a `TRUNCATE` or a rewriting `ALTER TABLE` waiting until the comparison ends, and the
comparison waits at most 60 s for one already running.

These are errors (exit 2):

- row-level security would hide rows from the user; connect as the owner or a role with `BYPASSRLS`;
- the columns change between the first look and the transaction;
- a connection pooler drops the session settings the comparison depends on;
- the operand is a materialized view or a foreign table, which PostgreSQL cannot lock this way.

A view that reads a materialized view or foreign table is compared, but only the ordinary tables
under it are locked. Rows that a remote server hides through its own row-level security are not
noticed.

### Duplicate keys

PostgreSQL looks for duplicate keys in a second query, which sorts the keys. The query is left out
when a unique index on an ordinary table already rules them out: valid, not partial, not deferrable,
not on an expression, and with all its columns in the key. The key must also be compared as stored,
and not be a float. The JSON's `"engine"` field says when this was done (`"duplicate_key_check"`).

If such an index is corrupt and the table does hold a key twice, a copy with the same two rows is
reported as identical instead of as an error.

### Types

| PostgreSQL | Compared as |
|---|---|
| `smallint`, `integer`, `bigint` | `SMALLINT`, `INTEGER`, `BIGINT` |
| `numeric(p,s)`, p ≤ 38 | `DECIMAL(p,s)` |
| `real`, `double precision` | `FLOAT`, `DOUBLE` |
| `boolean` | `BOOLEAN` |
| `text`, `varchar(n)`, `character(n)` | `VARCHAR`; `character(n)` without its trailing spaces |
| `date` | `DATE` |
| `timestamp`, `timestamptz` | `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE`, in UTC |
| `time` | `TIME`; every row is read |
| `uuid`, `bytea` | `UUID`, `BLOB` |

Other types in a compared column are refused by name (exit 2): `numeric` without precision or with
more than 38 digits, `interval`, `money`, arrays, enums, `timetz`, geometric and network types, and
`json`/`jsonb` unless named in [`--json-columns`](comparison-rules.md#comparing-a-copy). Leave the
column out with `--exclude`, or compare a view that casts it. `NaN` in a `numeric` and `infinity` in
a date or timestamp are errors too. A `numeric` against a float is compared by reading every row.

## Redshift and Databricks

> **Redshift was tested by hand, Databricks is not yet verified.** In January 2027 the Redshift tests
> ran on Redshift Serverless (4 RPU, version 1.0.635771): all supported types, a table of a million
> rows, masking policies, row-level security, locks and lost connections. Provisioned clusters were not
> tested. Databricks was written from the vendor's documentation and no test has connected to it. CI
> runs the Redshift SQL on a stand-in, PostgreSQL with substitute functions. The stand-in for
> Databricks is a local Apache Spark with Delta Lake, run by hand. Try either on a table whose answer
> you know, and please report what you see.

```bash
export REDSHIFT_HOST=... REDSHIFT_DATABASE=shop REDSHIFT_USER=checker REDSHIFT_PASSWORD=...
lake-sift redshift:sales.orders "delta:s3://lake/sales/orders" -k order_id

export DATABRICKS_SERVER_HOSTNAME=... DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/... DATABRICKS_TOKEN=...
lake-sift redshift:sales.orders databricks:main.sales.orders@12 -k order_id
```

| | Redshift | Databricks |
|---|---|---|
| Connection | `REDSHIFT_HOST`, `_PORT` (5439), `_DATABASE`, `_USER`, `_PASSWORD`, `_SSLMODE` (`verify-full` or `verify-ca`), or a service in `pg_service.conf` | `DATABRICKS_SERVER_HOSTNAME`, `_HTTP_PATH`, `_TOKEN`, or a profile in `.databrickscfg` with `host`, `token` and `http_path` or `warehouse_id` |
| Compute | a cluster or Serverless workgroup | a SQL warehouse |
| Tables | ordinary local tables | managed and external Delta tables in Unity Catalog |
| Point in time | one `READ ONLY` transaction | one Delta version, the newest at the start unless `@<version>` is given |

Only statements that read are sent. The checksums are computed in the service, as with PostgreSQL.
Two warehouse tables are each read at their own point in time.

### What is refused

A comparison that could say "same" without having seen every row and value is an error (exit 2):

- **Hidden rows and masked values.** Redshift: a table with row-level security or any dynamic
  data masking policy. Only a superuser or a user with the role `sys:secadmin` can see
  masking policies, so any other user is refused, [unless you take that on
  yourself](#a-redshift-user-who-cannot-see-masking-policies). Databricks: a table with a row filter, a column
  mask, or an inherited policy of either kind. Listing the policies needs `READ METADATA` or
  `MANAGE` on the table, or owning it.
- **Views**, materialized views, external and shared tables, and shallow clones.
- **A table that is replaced** during the comparison.
- **A result cut short**: the rows read must match the table's own `count(*)`.
- **Unexpected output or settings.** Before comparing, lake-sift has the service print known values
  and checks each one. It also checks that the session is in UTC, uses no result cache (Redshift),
  is in ANSI mode (Databricks) and compares text with case.

On Redshift, a `TRUNCATE` that commits between the snapshot and the lock makes the table look empty.
That shows as removed or added rows, unless the other side is empty too.

### A Redshift user who cannot see masking policies

Redshift does not tell an ordinary user that values are masked. lake-sift then cannot know whether it
compared the real values, and stops with exit code 2. If you know that no value of the table is masked
for this user, say so:

```bash
lake-sift redshift:sales.orders "delta:s3://lake/sales/orders" -k order_id --allow-unverified-masking
```

- The comparison runs, and exit codes `0` and `1` are about the values **this user was shown**. If some
  are masked after all, `0` can be wrong. We saw this on the real service: a masked column compared
  with a file of the masked values gave `0`.
- Redshift itself often stops this: it refuses to read a table with a masking policy or row-level
  security while `enable_case_sensitive_identifier` is not the user's default, and lake-sift turns
  that setting on. Where it is on by default for the user, Redshift does not refuse. Do not rely on it.
- The text, `--json` (`"not_verified"`) and `--markdown` reports all say that the absence of masking was
  stated by the user and could not be verified. So does `lake-sift batch`, where the option is
  `allow-unverified-masking = yes` for one table, and `result.not_verified` in Python.
- Everything else is refused as before. A masking policy that lake-sift does see, and row-level
  security, are errors with the option too.
- For a user who can see the policies the option changes nothing: they are checked. Without a Redshift
  table it is an error.

### Types and memory

Integers, `DECIMAL`, floats, `BOOLEAN`, text, `DATE`, timestamps and binary (Redshift `VARBYTE` up to
32,767 bytes) are read exactly. Redshift `TIME`, and a decimal against a float, are compared by
reading every row. Redshift `CHAR(n)` is read without its padding; trailing spaces of `VARCHAR`
count. Other types are refused by name: `SUPER`, `ARRAY`, `MAP`, `STRUCT`, `VARIANT`, `INTERVAL`,
geometry, text with a collation other than `UTF8_BINARY`, and Redshift `VARCHAR` over 65,535 bytes.

The Redshift driver holds a whole result in memory. With `--engine sql`, or when most buckets differ,
that is every row of the table.
