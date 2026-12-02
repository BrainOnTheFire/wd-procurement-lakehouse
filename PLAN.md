# PLAN — wd-procurement-lakehouse

> Working plan for implementation with Claude Code. Read together with
> [docs/architecture.md](docs/architecture.md) and [docs/data_model.md](docs/data_model.md).

## 1. Goal

A small but complete **incremental lakehouse** on Databricks Free Edition for a synthetic procurement
domain. It must be runnable end-to-end in a few minutes and explainable in an interview in ~10 minutes.

**What it demonstrates**
1. File-based ingestion: drop a file into a Volume → **file arrival trigger** → job runs.
2. Four formats: CSV, JSON (incl. nested), XML, Parquet — via **Auto Loader**.
3. **Hybrid orchestration**: a **Job** (trigger, task conditions, notifications) runs a
   **Lakeflow Declarative Pipeline** (bronze → silver → gold, drawn as a graph by Databricks).
4. **SCD Type 2** for dimensions (`AUTO CDC`) and point-in-time joins in gold; optional hand-written SCD-2 for comparison.
5. **Data quality**: expectations, quarantine tables with reason codes, per-file reconciliation.
6. **Metadata-driven** design: one `sources.yml` generates all pipeline tables.
7. **Engineering**: tests (pytest), lint, **Databricks Asset Bundles**, **GitHub Actions** CI/CD.

**Non-goals**: continuous streaming, ML, dashboards beyond simple SQL, real source APIs.

## 2. Ground rules

- **Synthetic data only.** No names, schemas, data or connection strings from any real project.
- **Code is written by the developer with Claude Code**; reviews and hints welcome, full solutions on request.
- **Small steps.** Each stage ends with something runnable and a green CI.
- **Check Free Edition compatibility** before adopting a feature (architecture.md §8).
- Technical terms stay in English in code, comments and docs.

## 3. Tech stack

| Area | Choice |
|---|---|
| Platform | Databricks Free Edition (serverless, Unity Catalog) |
| Language | Python 3.11+, PySpark; SQL where natural |
| Data movement | **Lakeflow Declarative Pipeline** (triggered, serverless): streaming tables, `AUTO CDC`, expectations, materialized views |
| Ingestion | Auto Loader (`cloudFiles`) inside the pipeline |
| Orchestration | **Databricks Job**: file arrival trigger → pipeline task → Python tasks |
| Deployment | Databricks Asset Bundles (`databricks.yml`), targets `dev` / `prod` |
| CI/CD | GitHub Actions |
| Tests | pytest + local PySpark (unit: config, rules, generator, reconcile logic); deployed run on `dev` (integration) |
| Lint / format | ruff |

## 4. Repository structure (target)

```
wd-procurement-lakehouse/
├── PLAN.md
├── README.md                     # pitch, diagrams, how to run the demo
├── databricks.yml                # bundle: variables, targets dev/prod
├── hatch_build.py                # build hook: content hash and git state into the wheel
├── resources/
│   ├── pipeline.yml              # procurement_pipeline (serverless, triggered)
│   └── jobs.yml                  # procurement_ingest (file trigger), generate_data, setup, smoke
├── conf/
│   └── sources.yml               # metadata for all 10 sources
├── src/procurement/
│   ├── build_info.py             # content hash; build information of the imported package
│   ├── config.py                 # load + validate sources.yml (pure Python, unit-tested)
│   ├── rules.py                  # rules → expectation dicts, inverted quarantine predicates, reason_code expr
│   ├── pipeline/                 # pipeline source code (generated from config)
│   │   ├── options.py            # Auto Loader options (pure Python, unit-tested)
│   │   ├── bronze.py
│   │   ├── silver.py
│   │   ├── gold.py
│   │   ├── fct_spend.sql         # the one gold MV in SQL, with liquid clustering
│   │   ├── package.py            # records the imported package in ops.pipeline_package
│   │   └── package_record.py     # the recorded row (unit-tested)
│   ├── ops/
│   │   ├── setup.py              # DDL: catalog, schemas, Volumes, ops tables; schema tags
│   │   ├── tags.py               # Unity Catalog tags as a desired state (pure Python, unit-tested)
│   │   ├── apply_tags.py         # apply_tags task: layer on tables, pii on columns
│   │   ├── deployed_package.py   # expected hash, from the wheel of the deployed pipeline
│   │   ├── reconcile.py          # reconcile task: counts, ingestion_log, run_log
│   │   ├── reconcile_rules.py    # which files, which status (pure Python, unit-tested)
│   │   ├── reconcile_queries.py  # per-file counting SQL
│   │   ├── event_log.py          # expectation metrics from the pipeline event log
│   │   ├── notify.py             # notify_on_failure task
│   │   ├── smoke_checks.py       # smoke job: read-only checks of a deployed target
│   │   ├── merge.py              # MERGE statements of the ops tables
│   │   └── run_log.py            # run_log rows
│   ├── generator/                # synthetic data: day0 + delta, bad rows, manifest
│   └── scd2_manual.py            # optional bonus (stage 10)
├── jobs/                         # thin entry points for Python tasks
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   ├── runbook.md                # failed runs, re-run, full refresh, trigger, package, CD
│   ├── demo.md                   # demo script (draft)
│   └── img/                      # architecture and data model diagrams (SVG)
└── .github/workflows/
    ├── ci.yml                    # PR: lint, unit tests, bundle validate
    └── cd.yml                    # main: deploy prod, smoke run
```

## 5. Stages

Each stage = one PR (or a few small ones). **DoD** = definition of done.

| # | Stage | Content | DoD |
|---|---|---|---|
| 0 | Skeleton & tooling | `pyproject.toml`, ruff, pytest, empty package, `databricks.yml` with `dev`/`prod`, `ci.yml` (lint + tests + `bundle validate`) | green CI on a PR; `databricks bundle deploy -t dev` works from laptop |
| 1 | Generator | day0 + delta (day0 only for `currency`, `payment_terms`), `small`/`full` scale, fixed seed, bad-row injection, `expected_rejections.json`; no Spark; runnable locally and as job `generate_data` writing to the Volume | same seed → identical files; unit tests on counts, formats, injected defects |
| 2 | UC setup | job `setup`: schemas, `landing` and `manifests` Volumes, `ops` tables | deploy + run on `dev` creates all objects; re-run is a no-op; `generate_data` runs on `dev`: data lands in `landing`, the manifest in `manifests` |
| 3 | Pipeline: bronze | `sources.yml` + config loader; pipeline generating bronze streaming tables for CSV/JSON/XML/Parquet with metadata columns | drop day0 → 10 bronze tables visible in the pipeline graph; second update with no new files loads 0 rows |
| 4 | Pipeline: quality + reference | `rules.py`; validation view (FK flags) → `silver_*_clean` (expect_all_or_drop) + `quarantine_*` (inverted rules + reason_code); typing with `try_cast`; silver for currency, payment_terms, exchange_rate (`AUTO CDC … SCD TYPE 1`) | unit tests for rule → predicate/reason generation; injected `exchange_rate` defects with outcome `QUARANTINED` appear in quarantine, `DEDUPED` ones appear once in silver (`currency` and `payment_terms` have no deltas, so no injected defects) |
| 5 | Pipeline: SCD-2 dimensions | `AUTO CDC … SCD TYPE 2` for location, spend_category, supplier, cost_center with `TRACK HISTORY ON` | after day0 + delta: expected number of versions per changed key (an out-of-order supplier record adds a historical version and leaves the current one unchanged); untracked column change creates no version |
| 6 | Pipeline: facts | PO header + exploded lines, invoice XML, payments Parquet; `AUTO CDC … SCD TYPE 1` with `SEQUENCE BY updated_at` (payments: `_file_modification_time`) | status updates applied; out-of-order update ignored; quarantine contents = manifest entries with outcome `QUARANTINED`; `DEDUPED` rows appear once |
| 7 | Pipeline: gold | 3 materialized views incl. point-in-time join | integration test: known supplier payment-terms change reflected correctly in `fct_spend` |
| 7a | Package freshness (before stage 8) | fix the stale package on `dev`, so that a normal `bundle run` uses the deployed code. Reproduced: warm development compute kept running the package of its first update, also after a new wheel version and file name; how Databricks does this internally is not known ([architecture.md §3](docs/architecture.md#3-unity-catalog-layout)). Add a guard: the pipeline records the package build (content hash, git sha; table property or column), and a SQL check compares it with the deployed one. The recorded value must come from inside the installed package: one read from bundle configuration or workspace files would look current while old code runs. It must also differ between two deploys of the same commit with different uncommitted changes | after a change to the package code, deploy + a normal update started shortly after a previous one runs the new code; the SQL check is OK then, and not OK when the recorded value differs from the deployed one |
| 8 | Job & ops | job `procurement_ingest`: file arrival trigger → `ingest_pipeline` → `reconcile` (`ALL_DONE`) → `notify_on_failure` (`AT_LEAST_ONE_FAILED`); `max_concurrent_runs: 1`; ops tables + event-log metrics; files rejected only for file-level defects (no row-share threshold) | generate delta → job starts by itself → all layers updated → `ingestion_log` rows reconcile (`rows_bronze = rows_silver_clean + rows_quarantined`); a broken file makes `reconcile` fail and notify run |
| 9 | CD & polish | `cd.yml`: deploy `prod` on merge to `main` + smoke run; README with both diagrams + demo script; `runbook.md`, including how to clear an `ingestion_log` row that stays an unresolved `MISMATCH` | merge to main deploys and passes smoke run; README explains the project in < 2 min |
| 10 | *Bonus*: manual SCD-2 | `scd2_manual.py` (hash + MERGE) for `supplier`, unit tests, comparison section in README | same input → same versions as AUTO CDC output |

**Possible later work** (not planned in any stage):
- Record a hash of `conf/sources.yml` next to the package hash in `ops.pipeline_package`.

**Order rationale:** generator first, so every later stage has realistic input and an expected-results
manifest to test against.

## 6. Decisions

| # | Decision | Status |
|---|---|---|
| D1 | Processing engine | ✅ **Hybrid**: Job orchestrates, one Lakeflow Declarative Pipeline holds bronze/silver/gold; Python tasks for reconcile/ops. Manual SCD-2 = optional stage 10 |
| D2 | Catalog | ✅ dedicated catalog `procurement` (Free Edition allows creating catalogs); created in stage 2, then `databricks.yml` default `catalog` switches from `workspace` to `procurement` |
| D3 | CI auth to Databricks | ✅ default taken: token in GitHub secrets `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, used by CI and CD (alternative, not tried: service principal / OAuth) |
| D4 | Late-arriving facts (`UNKNOWN_FK`) | ⏳ default: quarantine only (stretch: re-process quarantined rows on next run). Known cost since stage 6: `invoice.po_id` is checked against silver `purchase_order`, so one bad PO line also quarantines that PO's valid invoices, and they stay there when a corrected PO arrives ([architecture.md §5](docs/architecture.md#5-layers-inside-the-pipeline)) |

## 7. How to work with Claude Code

1. Start each session from this file + `docs/`; take the next unfinished stage.
2. Before coding a stage, agree its tests (DoD) first.
3. Keep PRs small; CI must be green before merge.
4. Update the status table below at the end of every session.

## 8. Status

| Stage | Status |
|---|---|
| 0 Skeleton & tooling | ✅ done |
| 1 Generator | ✅ done; `generate_data` (`small`, day0) ran on `dev`: 10 source files in `ops.landing`, the manifest in `ops.manifests` |
| 2 UC setup | ✅ done; `setup` ran twice on `dev` (catalog created by the first run, nothing changed by the second) |
| 3 Pipeline: bronze | ✅ done; on `dev` the first update wrote 5705 rows (day0) into 10 bronze tables, the second wrote 0; CSV columns are matched by header name |
| 4 Pipeline: quality + reference | ✅ done; on `dev` after delta 1, `exchange_rate` split 16 rows into 13 clean and 3 quarantined with the manifest's reason codes, its duplicate appears once, and [all checks](tests/integration/stage4_quality_checks.sql) are OK |
| 5 Pipeline: SCD-2 dimensions | ✅ done; on `dev` after delta 2, `supplier` has 36 versions of 32 keys, with 6 rows quarantined as the manifests expect; tracked and stale records added a version, email-only changes did not, and [all checks](tests/integration/stage5_scd2_checks.sql) are OK |
| 6 Pipeline: facts | ✅ done; on `dev` after delta 3, `purchase_order` has 515 rows with 1564 lines, `supplier_invoice` 412 and `invoice_payment` 362; quarantine matches the manifests, the stale PO and invoice of delta 3 were ignored in a later update than their current versions, and all [checks](tests/integration/stage6_facts_checks.sql) and the stage 5 checks are OK. Warm development compute kept an old wheel; fixed in stage 7a |
| 7 Pipeline: gold | ✅ done; on `dev` after delta 3, `fct_spend` has 412 invoices: the 20 of `SUP-00019` from before its delta 2 change keep `NET15`, `INV-0000411` has `NET30`, and all [checks](tests/integration/stage7_gold_checks.sql) and the stage 5 and 6 checks are OK. The views were recomputed completely or not at all, never incrementally. The time zone guard runs only when `fct_spend` is refreshed ([architecture.md §5](docs/architecture.md#5-layers-inside-the-pipeline)) |
| 7a Package freshness | ✅ done; on `dev` pipeline development mode is off, and each of two consecutive deploys ran its new code, on new compute, in an update of 148–158 s (103–114 s on warm compute). The [package check](tests/integration/stage7a_package_checks.sql) was OK after a deploy and update, NOT OK after a deploy without an update, and OK after the next one; the stage 5–7 checks are OK ([how it works](docs/architecture.md#package-record-and-check)) |
| 8 Job & ops | ✅ done; on `dev` the file arrival trigger on the managed `landing` Volume started deltas 4–8 by itself; the full job reconciled 68 files, failed with `notify_on_failure` on a missing-column file (delta 6) and an empty file (delta 7), and succeeded again on delta 8; the [stage 8 checks](tests/integration/stage8_job_ops_checks.sql) and those of stages 4–7a are OK. Both failed runs sent their email. The trigger is now paused on `dev` by default; `SCHEMA_DRIFT` is tested locally only ([results](docs/architecture.md#checked-on-dev-2026-11-28)) |
| 9 CD & polish | ✅ done; the merge to `main` deployed `prod` and passed the smoke run ([first CD run](docs/architecture.md#first-cd-run)), after one [bootstrap by hand](docs/architecture.md#first-prod-deploy); the trigger is paused on both targets and `prod` holds day 0. [README](README.md) with both diagrams and the [runbook](docs/runbook.md) are written; whether the README explains the project in < 2 min has not been tried on a reader. The [demo script](docs/demo.md) is a draft, to be refined with a reviewer, and not rehearsed. Full refresh, repair and a failed CD run have not been run |
| 9a SQL mart + liquid clustering | ✅ done; `fct_spend` moved from Python to [fct_spend.sql](src/procurement/pipeline/fct_spend.sql) in the same pipeline, with `${...}` configuration parameters, warn-only constraints and `CLUSTER BY (invoice_date, supplier_id)`. On `dev` the update recomputed it without a full refresh: 436 rows for 436 silver invoices, `SUP-00019` keeps `NET15` on its 20 earlier invoices and `INV-0000411` has `NET30`, `clusteringColumns` as expected, the time zone guard ran, stage 7 checks, smoke (4×OK) and the package check are OK. `CLUSTER BY AUTO` is accepted on Free Edition but chose no keys; `DESCRIBE DETAIL` rejects a materialized view ([architecture.md §5](docs/architecture.md#gold--materialized-views)) |
| 9b Tags | ✅ done; schemas get `layer` and `domain` from `setup`, the 45 streaming tables and materialized views get `layer` and 15 silver columns get `pii` (`email`, `tax_id` or `person_name`, from `pii_columns` in `sources.yml`) from the new `apply_tags` task after the update. It is a desired state: a second run issued nothing, and against the real catalog a wrong value, a stray tag and a changed kind were corrected while other keys stayed. Jobs and pipeline carry `project`, `env`, `owner` (`presets.tags`). Tags survived an update without changes, a full refresh of `fct_spend` and a new delta. Plain tags only: on Free Edition governed tags and ABAC masking work (a throwaway key, in a scratch schema, removed), but `pii` is not governed, so no masking; the steps are in [architecture.md](docs/architecture.md#tags). Bronze is not tagged; a definition change that recreates a table was not tried. The [checks](tests/integration/stage9b_tags_checks.sql) are OK |
| 10 Bonus: manual SCD-2 | ⬜ |

### Follow-ups

- **Stage 7 check 3 depends on how many deltas are loaded.** It expects invoices before every
  planted terms change, so with more than delta 3 loaded a later change can have none: on `dev`
  with 9 deltas, `delta_0009` (`SUP-00013`, 2026-01-09) is `CHECK` with `before_rows = 0` and no
  wrong rows (the same with the `main` query of `fct_spend`, 2026-12-02). Make the check judge
  only what the loaded data contains, for example `OK` when there are no rows to judge.
- **`pii` on the flat bronze columns** (`supplier.contact_email`, `supplier.tax_id`): find the
  bronze column of each configured silver column through the `rename` mapping (`SilverColumn.path`)
  and tag it when the path is a single name. Nested struct fields, such as `cost_center.owner`,
  stay untagged. Until then bronze relies on grants (engineers only); this project sets none
  ([architecture.md](docs/architecture.md#tags)).
- **Optional next stage: ABAC masking demo.** Make `pii` a governed tag with the allowed values
  `email`, `tax_id`, `person_name`, add a masking function per kind and a column mask policy on a
  schema. Governed tags and ABAC work on Free Edition (spike, 2026-12-02). Open: whether the
  existing plain `pii` tags become governed, and `ASSIGN` for the user of `apply_tags`.
