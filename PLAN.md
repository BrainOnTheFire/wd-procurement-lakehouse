# PLAN — wd-procurement-lakehouse

> Working plan for implementation with Claude Code. Read together with
> [docs/architecture.md](docs/architecture.md) and [docs/data_model.md](docs/data_model.md).

## 1. Goal

A small but complete **incremental lakehouse** on Databricks Free Edition for a synthetic procurement
domain. It must be runnable end-to-end in a few minutes and explainable in an interview in ~10 minutes.

**What it demonstrates**
1. File-based ingestion: drop a file into a Volume → **file arrival trigger** → job runs.
2. Four formats: CSV, JSON (incl. nested), XML, Parquet — via **Auto Loader**.
3. **Medallion** layers: bronze (raw) → silver (validated, versioned) → gold (marts).
4. **SCD Type 2** for dimensions (hash-based) and point-in-time joins in gold.
5. **Data quality**: file- and row-level checks, quarantine with reason codes, reconciliation.
6. **Metadata-driven** design: one `sources.yml` drives every source.
7. **Engineering**: tests (pytest), lint, **Databricks Asset Bundles**, **GitHub Actions** CI/CD.

**Non-goals**: real-time streaming, ML, dashboards beyond a simple SQL view, real source APIs.

## 2. Ground rules

- **Synthetic data only.** No names, schemas, data or connection strings from any real project.
- **Code is written by the developer with Claude Code**; reviews and hints welcome, full solutions on request.
- **Small steps.** Each stage ends with something runnable and a green CI.
- **Check Free Edition compatibility** before adopting a feature (see architecture.md §7).
- Technical terms stay in English in code, comments and docs.

## 3. Tech stack

| Area | Choice |
|---|---|
| Platform | Databricks Free Edition (serverless, Unity Catalog) |
| Language | Python 3.11+, PySpark; SQL for gold views where natural |
| Ingestion | Auto Loader (`cloudFiles`), `availableNow` trigger |
| Storage | Delta tables, UC Volumes |
| Orchestration | Databricks Jobs (file arrival trigger), defined in the bundle |
| Deployment | Databricks Asset Bundles (`databricks.yml`), targets `dev` / `prod` |
| CI/CD | GitHub Actions |
| Tests | pytest + local PySpark (unit), bundle-deployed job run (integration) |
| Lint / format | ruff |

## 4. Repository structure (target)

```
wd-procurement-lakehouse/
├── PLAN.md
├── README.md                     # pitch, diagram, how to run the demo
├── databricks.yml                # bundle: variables, targets dev/prod
├── resources/
│   ├── jobs.yml                  # procurement_ingest (file trigger), generate_data, setup
├── conf/
│   └── sources.yml               # metadata for all 10 sources
├── src/procurement/
│   ├── config.py                 # load + validate sources.yml
│   ├── bronze.py                 # Auto Loader readers per format
│   ├── checks.py                 # file/row checks → (valid_df, rejected_df)
│   ├── scd2.py                   # generic SCD-2 merge
│   ├── merge.py                  # SCD-1 merge / append+dedupe
│   ├── gold.py                   # marts
│   ├── ops_log.py                # run_log / ingestion_log / quarantine writers
│   └── generator/                # synthetic data: day0 + delta, bad rows, manifest
├── jobs/                         # thin entry points (task = one function call)
├── sql/setup/                    # schemas, volumes, ops tables
├── tests/
│   ├── unit/                     # checks, scd2, merge, generator (local Spark)
│   └── integration/              # end-to-end assertions against the dev target
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   └── runbook.md                # re-run, reset a source, troubleshooting (later)
└── .github/workflows/
    ├── ci.yml                    # PR: lint, unit tests, bundle validate
    └── cd.yml                    # main: deploy prod, smoke run
```

## 5. Stages

Each stage = one PR (or a few small ones). **DoD** = definition of done.

| # | Stage | Content | DoD |
|---|---|---|---|
| 0 | Skeleton & tooling | `pyproject.toml`, ruff, pytest, empty package, `databricks.yml` with `dev`/`prod` targets, `ci.yml` (lint + tests + `bundle validate`) | PR shows green CI; `databricks bundle deploy -t dev` works from laptop |
| 1 | Generator | day0 + delta for all 10 sources, `small`/`full` scale, fixed seed, bad-row injection, `expected_rejections.json`; runnable locally and as a job writing to the Volume | same seed → identical files; unit tests on counts, formats, injected defects |
| 2 | UC setup | setup job: schemas, `landing`/`checkpoints` Volumes, `ops` tables | deploy + run setup on `dev` creates all objects; re-run is a no-op |
| 3 | Bronze | `sources.yml` + config loader; Auto Loader for CSV/JSON/XML/Parquet; metadata columns; file-level checks; `ingestion_log` | drop day0 → 10 bronze tables; log row per file; re-run loads nothing new |
| 4 | Checks + reference data | `checks.py` (all check types from data_model §5), quarantine writer; silver for currency, payment_terms, exchange_rate | unit tests per check type; injected defects for these sources land in quarantine |
| 5 | SCD-2 dimensions | generic `scd2.py`; location, spend_category, supplier, cost_center | unit tests: new key / changed / unchanged / re-applied batch; delta run creates expected versions |
| 6 | Facts | PO JSON explode → header + lines; invoice XML; payments Parquet; merge with `updated_at` guard; FK checks against current dims | delta run: status updates applied, out-of-order update ignored, quarantine = manifest |
| 7 | Gold + reconciliation | 3 marts incl. point-in-time join; reconciliation check fails the run on mismatch | integration test: known supplier term change reflected correctly in `fct_spend` |
| 8 | Orchestration & demo | `procurement_ingest` job: file arrival trigger, task DAG (≤ 4 parallel), `max_concurrent_runs: 1`; `run_log` | generate delta → job starts by itself → all layers updated; demo script in README |
| 9 | CD & polish | `cd.yml`: deploy `prod` on merge to `main` + smoke run; README with diagram; `runbook.md` | merge to main deploys and passes smoke run; README explains the project in < 2 min |

**Order rationale:** generator first, so every later stage has realistic input and an expected-results
manifest to test against.

## 6. Job DAG (stage 8)

```
bronze_ingest (for_each source, concurrency 4)
   └─► silver_reference ─► silver_dimensions ─► silver_facts ─► gold ─► reconcile
```
`silver_dimensions` must precede `silver_facts` (FK checks use current dimensions).

## 7. Open decisions

| # | Decision | Default (recommended) | Alternative |
|---|---|---|---|
| D1 | Processing engine | **Jobs + PySpark** — SCD-2 and checks written explicitly, which is the point of the demo; fits "one active pipeline per type" | Lakeflow Declarative Pipelines (`AUTO CDC … STORED AS SCD TYPE 2`, expectations) — less code, but hides the mechanics. Possible bonus stage: re-implement one dimension with it for comparison |
| D2 | Catalog | use the workspace's default catalog, project schemas inside it | dedicated catalog, if Free Edition allows creating one |
| D3 | CI auth to Databricks | PAT in GitHub secrets (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`) | service principal / OAuth, if available on Free Edition |
| D4 | Late-arriving facts (`UNKNOWN_FK`) | quarantine only | retry quarantined rows on next run (stretch) |

## 8. How to work with Claude Code

1. Start each session from this file + `docs/`; take the next unfinished stage.
2. Before coding a stage, write/agree its tests (DoD) first.
3. Keep PRs small; CI must be green before merge.
4. Update the stage status table below at the end of every session.

## 9. Status

| Stage | Status |
|---|---|
| 0 Skeleton & tooling | ⬜ not started |
| 1 Generator | ⬜ |
| 2 UC setup | ⬜ |
| 3 Bronze | ⬜ |
| 4 Checks + reference | ⬜ |
| 5 SCD-2 dimensions | ⬜ |
| 6 Facts | ⬜ |
| 7 Gold + reconciliation | ⬜ |
| 8 Orchestration & demo | ⬜ |
| 9 CD & polish | ⬜ |
