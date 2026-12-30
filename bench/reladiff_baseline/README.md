# reladiff baseline

Reproduces the reladiff baseline measurements quoted in
[`docs/benchmarks.md`](../../docs/benchmarks.md). Raw results are JSON lines in
[`results/`](results/); this page lists the numbers and the conditions they were measured under.

## Setup

- **Host:** one disposable Ubuntu 24.04 machine, 8 vCPU / 32 GB (AWS EC2 Spot `m7i.2xlarge`,
  gp3 disk), terminated after the run. Measured 2026-12-22, one run per cell.
- **Database:** PostgreSQL 16, both tables in one server (databases `bench_a` and `bench_b`).
  The server time zone was deliberately `Asia/Seoul` to expose reladiff#96. Query counts, rows
  sent to the client, blocks read and server execution time come from `pg_stat_statements`.
- **Client:** on the same host over the unix socket, so **moving data cost no network time**.
- **Data** (`gen.py`): `id bigint PK, k text, f float8, d numeric(18,4), ts timestamptz,
  s text, n int (10% NULL)`, about 113 bytes per row as text, 1.37 GB per 10M-row table.
  Scenarios: `zero` (identical), `few` (10 updated, 5 deleted, 5 inserted = 20 keys), `many`
  (about 1% of rows updated, chosen by key hash, so scattered over the whole key space).
- **Tools:** reladiff 0.6.0 hashdiff (8 threads and 1 thread); DuckDB's postgres scanner
  pulling both tables and joining (FULL OUTER JOIN); a pure-Python sorted merge over
  server-side cursors; lake-sift 0.6.0 on the same data exported to Parquet.
- **Accuracy:** reported keys are compared with the precomputed set of truly different keys
  (`truth_N.json`).

## Speed and what was read (10M rows per side)

| Tool | Scenario | Threads | Time (s) | Client CPU (s) | Peak RSS (MB) | Queries | Rows sent to client | Server blocks read (MB) | Found / true |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| reladiff, `PGTZ=UTC` | zero | 8 | **11.19** | 0.21 | 32 | 84 | 208 | 2,877 | 0 / 0 |
| reladiff, `PGTZ=UTC` | few | 8 | **15.09** | 2.00 | 55 | 756 | 313,448 | 3,777 | 20 / 20 |
| reladiff, `PGTZ=UTC` | many | 8 | **44.91** | 31.11 | 249 | 4,180 | 20,002,256 | 12,978 | 100,040 / 100,040 |
| reladiff, server zone Seoul | few | 1 | 32.61 | 1.62 | 44 | 742 | 293,878 | 4,067 | 20 / 20 |
| DuckDB scanner, pull all + join | zero | auto | 2.27 | 6.76 | 1,649 | 636 | 40,004,750 | 4,638 | 0 / 0 |
| DuckDB scanner, pull all + join | few | auto | 2.28 | 6.72 | 1,650 | 636 | 40,004,750 | 4,638 | 20 / 20 |
| DuckDB scanner, pull all + join | many | auto | 2.36 | 7.03 | 1,668 | 636 | 40,004,750 | 4,661 | 100,040 / 100,040 |
| Python sorted merge | few | 1 | 35.31 | 28.15 | 31 | 1,008 | 20,000,000 | 2,731 | 20 / 20 |
| lake-sift 0.6.0 on a Parquet export | many | – | 5.5 | – | **3,839** | – | – | – | 100,040 / 100,040 |

The 1M-row rows are in `results/results.jsonl`. "Rows sent to client" is the sum of
`pg_stat_statements.rows`; the DuckDB scanner uses the COPY path, which counts about twice the
real number. Across a real network the pull-everything plan has to move about 2.26 GB of text
for 10M rows per side: roughly 18 s at 1 Gbps and 3 minutes at 100 Mbps (calculated, not
measured).

Cost of hashing inside Postgres (10M rows, warm cache, 4 parallel workers):

| Expression | Time (s) | ns per row |
|---|---:|---:|
| `count(*)` | 0.09 | 9.5 |
| reladiff-style md5 → 60-bit sum | 3.53 | 352.8 |
| `hashtextextended` sum | 1.46 | 146.1 |
| `hashtextextended` bit_xor | 1.34 | 134.2 |

## Accuracy probes

Each case differs in one or two rows; 5,001 identical filler rows make reladiff take its
checksum path (without them it downloads small tables whole; that first pass is
`results/accuracy_v1_tiny_tables.jsonl`).

| Case | What differs | reladiff (server zone) | reladiff (`PGTZ=UTC`) | DuckDB pull + join |
|---|---|---|---|---|
| separator_collision | `('a\|','b')` vs `('a','\|b')` | **reported equal** | **reported equal** | correct |
| null_vs_literal_null_text | NULL vs the text `'<null>'` | **reported equal** | **reported equal** | correct |
| decimal_scale | numeric(10,2) 1.10 vs numeric(12,4) 1.1001 | **reported equal** (rounds to the coarser scale) | **reported equal** | correct |
| ts_precision | timestamp(3) `.123` vs timestamp(6) `.123456` | **reported equal** (truncates to the coarser precision) | **reported equal** | correct |
| float_sum_rounding | 0.1+0.2 vs 0.3 (5.5e-17 apart) | equal, by design (rounding) | equal | different |
| null_vs_empty | NULL vs `''` | **error** (TypeError, reladiff#81) | **error** | correct |
| collation | text key, C vs ICU order | **error** (no text keys, reladiff#37) | **error** | correct |
| dup_key | key 1 twice on the left | correct | correct | **reported equal** (a plain join hides duplicates) |
| float_rel_1e13, float_abs_1e6, float_negzero, float_nan, int_vs_bigint, tstz (200k rows, 8 threads) | | correct | correct | correct |

**Time-zone bug at scale.** With the server zone `Asia/Seoul` and 8 threads, reladiff reported
**166,025 false differences** on identical 10M-row tables (`zero`), 332,007 keys for `few` and
2,213,986 for `many`. With 1 thread or `PGTZ=UTC` it was correct. This is open issue
[reladiff#96](https://github.com/erezsh/reladiff/issues/96). The reladiff speeds above are the
`PGTZ=UTC` runs that avoid it.

## Writes during the comparison

`inflight.py`: a 2M-row table. A writer thread applies inserts (30%), updates (55%) and deletes
(15%) to A at a fixed rate; a replica thread applies the same operations to B after a lag of L
seconds. 50 rows of B were changed beforehand and never fixed (**50 true differences**).
reladiff ran with 8 threads and `PGTZ=UTC`; then a re-check prototype looked the reported keys
up again on both sides after L+1 s, twice.

| Writes/s | Lag L (s) | reladiff time (s) | Writes in total | reladiff reported | **False differences** | Missed | Re-check: in flight | Confirmed | False differences after re-check |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 1 | 5.6 | 535 | 82 | 32 | 0 | 32 | 50 | 0 |
| 200 | 2 | 7.5 | 2,621 | 345 | 295 | 0 | 295 | 50 | 0 |
| 1,000 | 5 | 10.8 | 15,760 | 1,320 | 1,270 | 0 | 1,270 | 50 | 0 |

reladiff missed nothing but reported every row still in flight as a difference. In this run
the replica lag barely exceeded its setting (at most 0.1 s over); a lag longer than the wait
would make in-flight rows look confirmed.

## Not measured

Comparisons across a real network, tables of 100M rows or more, and large Iceberg or Delta
sources.

## Running it

Needs a disposable Ubuntu 24.04 host (8 vCPU / 32 GB was used; an EC2 Spot instance with
`shutdown -h +180` in user-data and terminate-on-shutdown). Run as root from this directory:

```bash
bash setup_host.sh        # PostgreSQL 16 (local socket, no passwords), venv with reladiff 0.6.0
./run_all.sh              # scale runs (1M, 10M), accuracy probes, in-flight scenario
./run_extra.sh            # reladiff again with PGTZ=UTC (separates reladiff#96 from speed)
```

Scripts: `gen.py` (tables + truth), `run_scale.py` (one timed run per process), `accuracy.py`
(known-answer probes), `inflight.py` (writes + lagged replica during the diff, plus a re-check
prototype). No credentials are used or stored; the server is reached over its unix socket.
