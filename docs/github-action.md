# GitHub Action

The action runs a diff in a workflow, writes the Markdown report to the job summary, can post it as a
pull request comment, and fails the step when the data differs.

```yaml
- uses: actions/setup-python@v5
  with:
    python-version: "3.12"

- uses: JeonDaehong/lake-sift@v0
  with:
    left: "iceberg:prod/sales.orders@main"
    right: "iceberg:prod/sales.orders@staging"
    key: order_id
    extras: iceberg
    comment: "true"      # needs pull-requests: write
  env:
    PYICEBERG_CATALOG__PROD__URI: ${{ secrets.ICEBERG_CATALOG_URI }}
```

Complete workflows are in [`examples/github-actions`](../examples/github-actions).

| Input | Default | |
|---|---|---|
| `left`, `right`, `key` | required | as on the [command line](usage.md) |
| `columns`, `exclude`, `tolerance`, `ignore-case`, `allow-duplicates`, `sample` | | passed to the command |
| `extras` | none | extras to install, such as `iceberg` or `iceberg,delta` |
| `version` | latest | lake-sift version to install |
| `fail-on-diff` | `true` | fail the step when the data differs; an error always fails |
| `comment` | `false` | post or update one comment on the pull request |

Outputs: `diff` (`true` or `false`), `exit-code`, and `report` (path of the Markdown file).

- Credentials come from the workflow's `env` and `secrets`.
- The report never contains cell values, and no input turns them on. Key values are shown, so do not
  use personal data as the key in a public repository. Error messages in the job log are
  [masked as far as possible](usage.md#masked-values).
- There is no input for `--schema-only`, `--preview`, `sql:` operands or the options for
  [comparing a copy](comparison-rules.md#comparing-a-copy). Run the command in a step of its own.
- `@v0` follows the latest 0.x release. Pin `@v0.7.0` to upgrade on your own schedule.

## Checking a code change

Comparing yesterday's table with today's mixes two causes: your change, and rows that arrived in the
meantime. To see only the effect of a change, run the old and the new code on the same pinned input
and compare the two outputs. [`examples/deployment-gate`](../examples/deployment-gate) does this for a
SQL model, with a workflow:

```bash
python examples/deployment-gate/run_gate.py --demo
```
