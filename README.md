# wd-procurement-lakehouse
A pet project on Databricks Free Edition, inspired by a Workday-ADF integration from my professional work: it’s small and illustrative, complete with CI/CD and tests.

All data is synthetic. See [PLAN.md](PLAN.md), [architecture](docs/architecture.md) and
[data model](docs/data_model.md).

## Getting started

### Prerequisites

- [uv](https://docs.astral.sh/uv/) (installs the Python version from `.python-version`)
- JDK 17 or newer, for local PySpark tests
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) (CI uses 1.28.0)
- A Databricks Free Edition workspace

### Local development

```bash
uv sync                      # create .venv with the package and dev tools
uv run pytest
uv run ruff check .
uv run ruff format --check .  # drop --check to apply formatting
```

`pyspark` is a dev dependency only. Databricks serverless provides Spark, and installing PySpark
there [breaks the session](https://docs.databricks.com/aws/en/compute/serverless/dependencies),
so do not move it to the runtime dependencies.

### Data generator

Plain Python (stdlib + pyarrow), no Spark. It writes source files to a local folder:

```bash
uv run python -m procurement.generator.cli --output data/generated                    # day0
uv run python -m procurement.generator.cli --output data/generated --run delta --day 1
```

| Option | Values (default first) |
|---|---|
| `--scale` | `small`, `full` ([row counts](docs/data_model.md#1-overview)) |
| `--seed` | `42`; the same arguments give the same files |
| `--run` / `--day` | `day0`, or `delta` with `--day 1`…`365` |
| `--bad-file` | `none`, `empty`, `missing_column`: one extra bad supplier file |
| `--manifest-output` | `<output>/_manifest` |

Each run writes `<source>/<source>_<timestamp>.<ext>` files and
`<manifest-output>/<run>/expected_rejections.json`, which lists every injected defect and its
expected outcome. A delta does not need the files of earlier runs: it replays them in memory, so
later days of the `full` scale take noticeably longer.

### Databricks authentication

Log in once; the CLI stores the profile in `~/.databrickscfg`, outside the repo:

```bash
databricks auth login --host https://<your-workspace-host>
```

Alternatively, set the `DATABRICKS_HOST` and `DATABRICKS_TOKEN` environment variables.
If you have several profiles, add `-p <profile>` to the commands below.

### Bundle

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

`dev` is the default target and uses the schema prefix `dev_`; `prod` uses no prefix.
The catalog defaults to `procurement`; to use another one, pass `--var="catalog=<name>"` to both
`deploy` and `run`.
A deploy builds the project wheel with `uv build` and creates the jobs in
[resources/jobs.yml](resources/jobs.yml).

Run the `setup` job first. It creates whatever is missing of the catalog, the `bronze`, `silver`,
`gold` and `ops` schemas (with the schema prefix, e.g. `dev_ops`), the `ops.landing` and
`ops.manifests` Volumes, and the `ops.run_log` and `ops.ingestion_log` tables. Running it again
changes nothing. It does not alter an existing table whose columns differ from the code.

```bash
databricks bundle run setup -t dev
```

If the workspace does not allow creating a catalog from a job, the run fails with a message saying
so: create the catalog once in Catalog Explorer (default storage) and run `setup` again.

The `generate_data` job then writes data to the `ops.landing` Volume and manifests to the
`ops.manifests` Volume:

```bash
databricks bundle run generate_data -t dev
databricks bundle run generate_data -t dev --params run=delta,day=1
```

### Pipeline

A deploy also creates `procurement_pipeline` ([resources/pipeline.yml](resources/pipeline.yml)),
a serverless, triggered Lakeflow Declarative Pipeline. Its bronze layer is one streaming table per
source in [conf/sources.yml](conf/sources.yml), loaded by Auto Loader from `ops.landing/<source>/`.
Silver covers the reference tables (`currency`, `payment_terms`, `exchange_rate`), the
dimensions (`location`, `spend_category`, `supplier`, `cost_center`) and the facts
(`purchase_order` with `purchase_order_line`, `supplier_invoice`, `invoice_payment`): rows that
pass the checks go to `silver_<source>_clean` and from there, deduplicated by `AUTO CDC`, to the silver table; the
others go to `quarantine_<source>` with the reason
([how it works](docs/architecture.md#5-layers-inside-the-pipeline)). The dimensions keep their
history (SCD Type 2: `__START_AT`, `__END_AT`). Run the pipeline after
`generate_data`, because every source folder must exist:

```bash
databricks bundle run procurement_pipeline -t dev
```

Gold is three materialized views, refreshed by the same update
([definitions](docs/data_model.md#6-gold-marts)):

| Table | One row per |
|---|---|
| `fct_spend` | invoice, with the supplier as of `invoice_date`, the cost center as of the PO's `order_date`, and USD amounts |
| `supplier_payment_performance` | supplier and invoice month: days to pay, share paid on time, open amount |
| `spend_by_category_month` | month, category (all levels) and cost center: committed and invoiced spend |

`fct_spend` shows the point-in-time join: an invoice keeps the payment terms that its supplier had
on the invoice date, also after the supplier changes them
([the rule](docs/architecture.md#5-layers-inside-the-pipeline)). The expectations on gold data
only warn. One expectation fails the update: a guard that the session time zone is the pinned
`UTC`, checked whenever `fct_spend` is refreshed.

**Known issue: stale package in development mode.** On `dev` (2026-11-28, CLI 1.28.0) an update
after a deploy ran an older version of the `procurement` package, although the deployed wheel was
new. The likely cause is that development updates reuse warm compute: stopping the pipeline did not
help, and neither did a wheel with a new version in its file name. The sign is an error that
contradicts the deployed code, such as `unknown fields` for a setting that the code supports. An
update outside development mode did pick up the new package:

```bash
databricks pipelines start-update <pipeline_id> --development=false
```

Each update loads only new files. The SQL checks of the deployed tables are in
[tests/integration/](tests/integration/).

### CI

[ci.yml](.github/workflows/ci.yml) runs on every pull request: ruff, pytest and
`databricks bundle validate` for both targets. It needs the repository secrets `DATABRICKS_HOST`
and `DATABRICKS_TOKEN`.
