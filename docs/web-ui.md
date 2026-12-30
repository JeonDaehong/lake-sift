# Web UI

A local page that runs comparisons and keeps their history. It uses the same engine and the same
source syntax as the command line.

```bash
pip install "lake-sift[web]"
lake-sift web                    # http://127.0.0.1:7438
lake-sift web --port 8000 --db ./history.db
```

- **Runs:** every run with its status, change counts, duration, and a strip with the recent results
  of the same comparison.
- **Grid:** one row per comparison, one column per day, hour or minute. A cell shows the latest run
  in that period and links to it. Runs with another mode, key or other options get their own row.
- **New diff:** a form for the two sources, the key and the options.
- **Run page:** counts, schema changes, changed columns, example rows by key, and buttons to run
  again, edit or delete.
- **Connections:** which adapters are installed, whether AWS credentials are found, and the catalogs
  in `~/.pyiceberg.yaml`. Secrets are neither shown nor entered here. The server reads data with the
  [credentials of its own environment](sources.md#credentials).

It has no scheduler. Run `lake-sift` from Airflow, Dagster or CI for that.

## Security

There is no login. By default the server listens on this machine only, and refuses form posts from
other sites and unknown `Host` headers. With `--host 0.0.0.0`, anyone who can reach the port can run
comparisons with the server's credentials, so put it behind a proxy that authenticates.

## What is stored

The history is a SQLite file, `~/.lake-sift/history.db` unless `--db` says otherwise. A run keeps its
counts and at most 200 added rows, 200 removed rows and 500 changed cells, with every value but the
key masked. `lake-sift web --show-values` stores and shows the values.

Runs saved by a version before 0.7 may contain values. They are shown masked but stay in the file
until you delete the run.
