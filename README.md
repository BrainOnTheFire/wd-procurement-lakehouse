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
[resources/jobs.yml](resources/jobs.yml). The build hook ([hatch_build.py](hatch_build.py)) writes
a hash of the package files and the git state into the wheel
([the package check](#package-check)).

Run the `setup` job first. It creates whatever is missing of the catalog, the `bronze`, `silver`,
`gold` and `ops` schemas (with the schema prefix, e.g. `dev_ops`), the `ops.landing` and
`ops.manifests` Volumes, and the `ops.run_log`, `ops.ingestion_log` and
`ops.expectation_metrics` tables. Running it again changes nothing. It does not alter an existing table whose columns differ from the code.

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

**Pipeline development mode is off, also on `dev`.** Warm development compute kept running the
`procurement` package of its first update after later deploys. The first sign, in stage 6, was an
`unknown fields` error for a setting that the deployed code supported: apparently a new `conf/`
read by old code. The `dev` target therefore turns pipeline development mode off:
updates start more slowly, but run the deployed package
([evidence and trade-offs](docs/architecture.md#3-unity-catalog-layout)). Do not start a
development update by hand (`--development=true`, or development mode in the UI).

Each update loads only new files. The SQL checks of the deployed tables are in
[tests/integration/](tests/integration/).

### Ingest job

`procurement_ingest` ([resources/jobs.yml](resources/jobs.yml)) runs the pipeline and then checks
it ([how it works](docs/architecture.md#6-operational-tables-ops)):

1. `ingest_pipeline` runs a pipeline update.
2. `reconcile` checks every new file (`rows_bronze = rows_silver_clean + rows_quarantined`),
   writes `ops.ingestion_log`, `ops.run_log` and `ops.expectation_metrics`, and fails on a
   mismatch or a rejected file (empty, missing column, schema drift).
3. `notify_on_failure` runs after a failure and fails on purpose, so that the run fails and the
   job sends its failure email to the user who deployed it.

**The file arrival trigger is paused by default on `dev` and `prod`**, to save quota. Start the
job by hand:

```bash
databricks bundle run procurement_ingest -t dev
```

For a demo or a test, deploy with the trigger on. Then any new file in `ops.landing` starts a run,
also one that `generate_data` writes:

```bash
databricks bundle deploy -t dev --var ingest_trigger_pause_status=UNPAUSED
```

To see a failing run, add a bad file to a delta that has not been generated yet:

```bash
databricks bundle run generate_data -t dev --params run=delta,day=9,bad_file=missing_column
```

Afterwards, pause the trigger again with a normal `databricks bundle deploy -t dev`.

#### Package check

Did the last update run the deployed package? Each update records the build information of the
package that it imported in `ops.pipeline_package`. After a deploy and a run:

1. Get the expected hash. The command finds the wheel in the deployed pipeline settings, downloads
   it and prints the content hash from inside it (add `-p <profile>` if you need one):

   ```bash
   uv run python -m procurement.ops.deployed_package --target dev
   ```

2. Run [stage7a_package_checks.sql](tests/integration/stage7a_package_checks.sql) in the SQL editor
   and give that hash as `:expected_content_hash`. For another target or catalog, change the table
   name in the file.

`OK` means that the recorded hash is the deployed one. `NOT OK` means that it is not, for example
after a deploy that no update has run yet. Check also that the update succeeded
([what the check does not show](docs/architecture.md#package-record-and-check)).

### CI

[ci.yml](.github/workflows/ci.yml) runs on every pull request: ruff, pytest and
`databricks bundle validate` for both targets. It needs the repository secrets `DATABRICKS_HOST`
and `DATABRICKS_TOKEN`.

[cd.yml](.github/workflows/cd.yml) runs on a push to `main`, except a docs-only one: the same
checks, then it deploys `prod`, runs `setup`, `procurement_ingest` and the `smoke` job
([how it works](docs/architecture.md#continuous-deployment)).
