# wd-procurement-lakehouse

An incremental **lakehouse on Databricks Free Edition** for a synthetic procurement domain: drop
files into a Volume, and a job loads them through bronze, silver and gold, keeps dimension history,
sets bad rows aside with a reason, and reports a bad file by email.

A pet project on Databricks Free Edition, inspired by a typical HR/ERP → cloud data integration: it’s small and illustrative, complete with CI/CD and tests. All data is synthetic.

- **Ingestion:** CSV, JSON (nested), XML and Parquet through Auto Loader, started by a file arrival
  trigger (paused by default, to save quota).
- **History:** SCD Type 2 dimensions with `AUTO CDC`; gold joins them **as of the business date**.
- **Data quality:** one [config file](conf/sources.yml) generates the tables and their rules;
  rejected rows go to quarantine, and every checked file must satisfy
  `rows_bronze = rows_silver_clean + rows_quarantined`.
- **Engineering:** Databricks Asset Bundles, GitHub Actions CI/CD with a smoke check, pytest with
  local Spark.

## Architecture

![Architecture: GitHub Actions deploys an Asset Bundle to dev and prod. A file arrival trigger starts the job procurement_ingest, which runs one Lakeflow pipeline from bronze to gold, then reconciles each file and sends an email on failure.](docs/img/architecture.svg)

A **job** orchestrates: trigger, conditions, notifications. One **pipeline** moves the data:
bronze → validated and quarantined rows → silver → gold. Python tasks only observe and report.
[Design and decisions](docs/architecture.md).

## Code architecture

![Runtime flow: the Lakeflow runtime loads bronze.py, silver.py, gold.py, fct_spend.sql and package.py and calls their @dp functions; the Jobs scheduler runs each task's jobs/*.py entry point, which calls main() in the procurement package; cd.yml runs setup, procurement_ingest and smoke; conf/sources.yml is read by bronze, silver, reconcile, apply_tags and smoke.](docs/img/runtime_flow.svg)

**Who calls whom.** Platform engines are on the left: the Lakeflow pipeline runtime, the Jobs
scheduler with its file arrival trigger, and GitHub Actions. Every job task leads to a six-line
`jobs/*.py` entry point and on to the function it calls. Violet dashed arrows mark where the platform
calls our code, for example the runtime calling the functions registered with `@dp` decorators.
Solid arrows mark our code calling our code. `conf/sources.yml` drives bronze, silver, reconcile and
the tags.

![Module map: the packages procurement.pipeline, procurement.ops and procurement.generator with their key modules and import arrows; ops.reconcile_queries and ops.smoke_checks import pipeline.columns and pipeline.options; the generator imports nothing outside itself; config, rules and build_info are shared.](docs/img/module_map.svg)

**Module map.** The 21 key modules of `src/procurement`. An arrow A → B means A imports B; chips
name the shared modules a box also imports. The pipeline stays thin: `gold` gets its SQL from
`marts`, and `silver` builds its expressions with `columns`. The red arrows are the only imports
from `ops` into `pipeline`. The generator is isolated.

![Sequence of one landed file: the trigger starts procurement_ingest, the pipeline update runs bronze to gold, reconcile reads the landing files and table counts and writes ingestion_log, expectation_metrics and run_log; if a file is REJECTED or MISMATCH or the update failed, reconcile fails, notify_on_failure fails the run and the job's email_notifications.on_failure sends an email.](docs/img/file_sequence.svg)

**Life of one file.** A file lands, the trigger starts `procurement_ingest`, and the pipeline update
takes it from bronze to gold. `reconcile` then gives the file a status in `ingestion_log`: LOADED,
PARTIAL, REJECTED or MISMATCH. The `alt` block shows both outcomes. Either the run succeeds
quietly, or `reconcile` and `notify_on_failure` fail it, and the job's failure notification sends
the email. A MISMATCH file is checked again by the next run.

## Data model

![Data model: reference tables, SCD-2 dimensions, fact tables and three gold views, with foreign keys. fct_spend joins the supplier version valid on the invoice date and the cost center version valid on the order date.](docs/img/data_model.svg)

10 source files → 11 silver tables → 3 gold marts. [Columns, rules and metrics](docs/data_model.md).

Governance: schemas, tables and personal-data columns carry Unity Catalog tags (`layer`, `domain`,
`pii`), and the jobs and the pipeline carry resource tags (`project`, `env`, `owner`). Tags are
metadata only; masking would need `pii` as a governed tag and an ABAC policy, which is described
but not built. [Tags](docs/architecture.md#tags).

The pipeline mixes Python and SQL: `fct_spend` is a SQL materialized view
([fct_spend.sql](src/procurement/pipeline/fct_spend.sql)) with liquid clustering on
`invoice_date, supplier_id`, and the other marts are Python. At this data volume the clustering
is a demonstration, not a speed-up; with real query history, `CLUSTER BY AUTO` would be the
default. [Why](docs/architecture.md#gold--materialized-views).

## Results

Measured on 2026-11-28 on `small` scale data (seed 42). These are single runs on little data, not
benchmarks.

| What | Where | Result |
|---|---|---|
| **Point-in-time join:** a supplier changes its payment terms from `NET15` to `NET30` | dev | its 20 earlier invoices keep `NET15` in `fct_spend`; the invoice from after the change has `NET30` |
| **SCD-2** after day 0 and 2 deltas | dev | `supplier` has 36 versions of 32 keys; email-only changes added none; a late record went into the history |
| **Quarantine:** `exchange_rate` in delta 1 | dev | 16 rows → 13 clean, 3 quarantined with the expected reason codes; the duplicate appears once |
| **Trigger and reconciliation**, day 0 and deltas 1–8 | dev | deltas 4–8 started by the trigger; 68 files reconciled; a file with a missing column and an empty file each failed their run and sent the email; the next delta succeeded |
| **Backfill** of day 0 | prod | 5705 rows in 10 files, all `LOADED`, in 295 s |
| **CD** after a merge to `main` | prod | deploy, setup, ingest and smoke succeeded; the deploy job took 6 min 35 s |

**Not verified:** a full refresh and a job repair; updates of the `dev` and `prod` pipelines at the
same time; the file arrival trigger and the failure email on `prod`; files that arrive during a
run; the `SCHEMA_DRIFT` file check on Databricks (local tests only); a failed CD run.

## Run it

**You need:** [uv](https://docs.astral.sh/uv/), JDK 17 or newer (local Spark tests), the
[Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) (CI uses 1.28.0) and a
Databricks Free Edition workspace.

### Locally

```bash
uv sync                      # .venv with the package and dev tools
uv run pytest
uv run ruff check .
uv run ruff format --check .  # drop --check to apply formatting
uv run python -m procurement.generator.cli --output data/generated                    # day0
uv run python -m procurement.generator.cli --output data/generated --run delta --day 1
```

`pyspark` is a dev dependency only. Databricks serverless provides Spark, and installing PySpark
there [breaks the session](https://docs.databricks.com/aws/en/compute/serverless/dependencies),
so do not move it to the runtime dependencies.

The generator is plain Python (stdlib + pyarrow). It writes
`<source>/<source>_<timestamp>.<ext>` files and a manifest, `expected_rejections.json`, which lists
every injected defect and its expected outcome. A delta does not need the files of earlier runs.

| Option | Values (default first) |
|---|---|
| `--scale` | `small`, `full` ([row counts](docs/data_model.md#1-overview)) |
| `--seed` | `42`; the same arguments give the same files |
| `--run` / `--day` | `day0`, or `delta` with `--day 1`…`365` |
| `--bad-file` | `none`, `empty`, `missing_column`: one extra bad supplier file |
| `--manifest-output` | `<output>/_manifest` |

### On Databricks (`dev`)

```bash
databricks auth login --host https://<your-workspace-host>   # stored outside the repo
databricks bundle deploy -t dev              # builds the wheel, creates the jobs and the pipeline
databricks bundle run setup -t dev           # catalog, schemas, Volumes, ops tables; safe to repeat
databricks bundle run generate_data -t dev   # day0 files into the landing Volume
databricks bundle run procurement_ingest -t dev
databricks bundle run generate_data -t dev --params run=delta,day=1
databricks bundle run procurement_ingest -t dev
```

- Instead of logging in you can set `DATABRICKS_HOST` and `DATABRICKS_TOKEN`. With several
  profiles, add `-p <profile>`.
- `dev` is the default target and uses the schema prefix `dev_`; `prod` uses none. The catalog is
  `procurement`; for another one, pass `--var="catalog=<name>"` to every `deploy` and `run`. If a
  job may not create the catalog, create it once in Catalog Explorer and run `setup` again.
- Load day0 before the first pipeline run: every source folder must exist.
- The trigger is paused, so you start the job yourself. To let new files start it, see
  [the runbook](docs/runbook.md#trigger-pause-and-unpause).
- **Pipeline development mode is off, also on `dev`:** warm compute kept running old package code.
  Do not start a development update by hand ([why](docs/architecture.md#3-unity-catalog-layout)).

## CI/CD

| Workflow | When | What |
|---|---|---|
| [ci.yml](.github/workflows/ci.yml) | every pull request | ruff, pytest, `bundle validate` for both targets |
| [cd.yml](.github/workflows/cd.yml) | merge to `main` (not for docs only), or by hand | the CI checks again, deploy `prod`, `setup`, one ingest run, the `smoke` job ([how](docs/architecture.md#continuous-deployment)) |

Both need the repository secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`. `dev` and `prod` share
one Free Edition workspace: separate schemas, one quota. Before CD's first run, `prod` was
[loaded once by hand](docs/architecture.md#first-prod-deploy).

## More

| Document | Content |
|---|---|
| [Architecture](docs/architecture.md) | design, decisions, what was checked on Databricks |
| [Data model](docs/data_model.md) | sources, columns, quality rules, gold definitions |
| [Runbook](docs/runbook.md) | failed runs, re-run and repair, `MISMATCH`, full refresh, trigger, package check, CD |
| [Demo script](docs/demo.md) | **draft**: good delta, bad file, recovery, point-in-time |
| [tests/integration/](tests/integration/) | SQL checks of the deployed tables |
| [PLAN.md](PLAN.md) | stages, decisions, status |
