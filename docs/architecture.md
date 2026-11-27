# Architecture

> Pet project: incremental lakehouse for a synthetic **procurement** domain on **Databricks Free Edition**.
> Loosely modelled on patterns from a real-world Workday → Azure Data Factory integration
> (metadata-driven ingestion, raw landing, SCD-2, per-run logging) — re-designed for Databricks.
> All data is synthetic. No real schemas, names or connection details are used.

## 1. Design in one picture — two levels

The solution is a **hybrid**: a **Job** orchestrates, a **Lakeflow Declarative Pipeline** moves data.

**Level 1 — Job `procurement_ingest`** (what runs, in which order, under which conditions)

```mermaid
graph LR
  T["file arrival trigger<br/>ops.landing/"] --> P["1. ingest_pipeline<br/>(pipeline task)"]
  P --> R["2. reconcile<br/>(Python)<br/>run_if: ALL_DONE"]
  R --> N["3. notify_on_failure<br/>(Python)<br/>run_if: AT_LEAST_ONE_FAILED"]
```

**Level 2 — Pipeline `procurement_pipeline`** (how data flows table to table; the graph is drawn by Lakeflow)

```mermaid
graph LR
  L[("UC Volume<br/>ops.landing/&lt;source&gt;/")] --> B["bronze_*<br/>streaming tables<br/>Auto Loader"]
  B --> C["silver_*_clean<br/>expectations"]
  B --> Q["quarantine_*<br/>rows failing rules + reason"]
  C --> S2["silver dims<br/>AUTO CDC SCD-2"]
  C --> S1["silver facts<br/>AUTO CDC SCD-1"]
  S2 & S1 --> G["gold_*<br/>materialized views"]
```

Plus Unity Catalog **Lineage** on every table, for free.

## 2. Responsibilities

| Component | Owns | Does not own |
|---|---|---|
| **Data generator** (job `generate_data`) | writes day0 / delta files + `expected_rejections.json` into the Volume | anything downstream |
| **Pipeline** | bronze → silver → gold, incremental state (checkpoints), data-quality expectations, quarantine tables, SCD-1/SCD-2 | run bookkeeping, cross-run reports |
| **Job** | trigger, task order, conditions, retries, `max_concurrent_runs: 1`, notifications | data transformations |
| **`reconcile` task** (Python) | per-file reconciliation, `ops.ingestion_log`, `ops.run_log`, reading expectation metrics from the pipeline **event log**; fails the job on mismatch | modifying business tables |

Rule of thumb: **anything that transforms business data lives in the pipeline; anything that observes
or reports on a run lives in Python tasks.**

## 3. Unity Catalog layout

| Object | Name (prod target) | Purpose |
|---|---|---|
| Catalog | `${catalog}` (bundle variable; default = workspace catalog) | |
| Schemas | `bronze`, `silver`, `gold`, `ops` | pipeline publishes to bronze/silver/gold; Python tasks own `ops` |
| Volume | `ops.landing` | incoming files: `landing/<source>/<source>_<yyyyMMdd_HHmmss>.<ext>` |

Checkpoints and schema locations are managed by the pipeline — no checkpoint Volume needed.

**Environments.** Free Edition = one workspace, so `dev` and `prod` are **bundle targets** that differ by
schema prefix (`dev_bronze`, … vs `bronze`, …) and by pipeline/job name suffix.

## 4. Metadata-driven pipeline

One config file `conf/sources.yml` describes every source. The pipeline source code **loops over the
config and generates tables**, so adding a source = adding a config block + a generator:

```yaml
supplier:
  format: csv                        # csv | json | xml | parquet
  reader_options: {header: true}
  schema: "supplier_id STRING, supplier_name STRING, ..."   # explicit, no inference
  keys: [supplier_id]
  load_type: scd2                    # scd2 | scd1 | append | snapshot
  sequence_by: updated_at
  track_history_columns: [supplier_name, status, payment_terms_code, ...]
  rules:                             # row-level SQL predicates → expectations + quarantine reason codes
    NULL_KEY:     "supplier_id IS NOT NULL"
    BAD_ENUM:     "status IN ('ACTIVE','ON_HOLD','INACTIVE')"
  foreign_keys:                      # checked via a left join before the split (expectations can't run subqueries)
    payment_terms_code: payment_terms
    spend_category_id:  spend_category
```

(Same idea as the registry table that drove routing in the original integration.)

## 5. Layers inside the pipeline

### bronze — raw, append-only
- Streaming table per source; Auto Loader (`cloudFiles`) with explicit schema and `_rescued_data`.
- Metadata columns: `_source_file` (`_metadata.file_path`), `_file_modification_time`, `_ingested_at`.
- Nested JSON (purchase orders) and XML (invoices, `rowTag = Invoice`) stored as read; flattening in silver.

### silver — validated, typed, versioned
**Quality split (the quarantine pattern):** first a validation view joins each row to its referenced
tables and adds `fk_ok_<column>` flags (→ reason `UNKNOWN_FK`); then rules from config produce two outputs:
- `silver_<source>_clean` — streaming table with `@dp.expect_all_or_drop(rules)`; only valid rows.
- `quarantine_<source>` — streaming table with the **inverted** rules; adds `reason_code`
  (first failing rule) and the original record. Expectations alone drop rows silently — this keeps them.

**Load patterns:**

| Pattern | Used for | Mechanism |
|---|---|---|
| `scd2` | location, spend_category, supplier, cost_center | `AUTO CDC … STORED AS SCD TYPE 2`, `SEQUENCE BY updated_at`, `TRACK HISTORY ON` the configured columns → `__START_AT` / `__END_AT` |
| `scd1` | purchase_order, purchase_order_line, supplier_invoice | `AUTO CDC … STORED AS SCD TYPE 1`, `SEQUENCE BY updated_at` — out-of-order updates are handled by the engine |
| `append` | invoice_payment, exchange_rate | streaming table, dedupe on key |
| `snapshot` | currency, payment_terms | small lookups; latest file wins (AUTO CDC SCD-1 on key) |

Purchase orders: one bronze table → two silver flows (header, exploded lines). A PO with any invalid
line is quarantined as a whole.

### gold — materialized views
- `fct_spend` — invoices joined to supplier / cost center **as of the business date**
  (`invoice_date BETWEEN __START_AT AND COALESCE(__END_AT, '9999-12-31')`), amounts in USD via `exchange_rate`.
- `supplier_payment_performance` — days-to-pay, on-time % vs payment terms.
- `spend_by_category_month` — spend rolled up through the category hierarchy.

## 6. Operational tables (`ops`, written by the `reconcile` task)

| Table | Grain | Key columns |
|---|---|---|
| `run_log` | job run × task | `job_run_id, task, started_at, finished_at, status, error_message` |
| `ingestion_log` | file | `job_run_id, source, file, rows_bronze, rows_silver, rows_quarantined, status (LOADED / PARTIAL / REJECTED)` |
| `expectation_metrics` | run × table × rule | taken from the pipeline **event log** (`event_log()` TVF): passed / failed counts per expectation |

**Reconciliation rule:** for every file processed in this run,
`rows_bronze = rows_silver + rows_quarantined`. Mismatch → task fails → `notify_on_failure` runs.

**File-level problems** (empty file, missing column, schema drift) are detected here too: an empty file
produces no bronze rows; a missing column shows up as `_rescued_data` / null keys and the whole file is
marked `REJECTED` when its quarantine share exceeds a threshold.

## 7. Re-runs and idempotency

- The pipeline is **triggered** (not continuous): each job run processes only new files, then stops.
- Re-running does not re-read files — Auto Loader state is kept by the pipeline.
- AUTO CDC with `SEQUENCE BY` makes re-applied or out-of-order records safe.
- Full rebuild = pipeline **full refresh** (documented runbook step), optionally per table.
- Job `max_concurrent_runs: 1` — a second trigger waits instead of overlapping
  (the original integration had no working concurrency guard).

## 8. Free Edition constraints

| Constraint | How the design respects it |
|---|---|
| Serverless only | serverless pipeline + serverless job tasks; no cluster config |
| ≤ 5 concurrent job tasks | job has 3 tasks; parallelism lives inside the pipeline |
| One active pipeline per type | exactly one pipeline holds all layers |
| Limited outbound internet | generator uses stdlib + PySpark only |
| Fair-usage quota | demo-sized volumes (data_model.md), `small` scale for tests |
| Single workspace | dev/prod via bundle targets + schema prefix |

## 9. Optional bonus — SCD-2 "by hand"

To show the mechanics hidden by AUTO CDC: a pure-PySpark module `scd2_manual.py` (hash of tracked
columns → close current row → insert new version via `MERGE`), unit-tested locally and applied to one
dimension in a separate schema. The README then compares both implementations side by side.

## 10. Mapping to the original integration (for interviews)

| Original (ADF + SQL Server) | Here (Databricks) |
|---|---|
| Registry table decides routing (`EtlRunType`) | `conf/sources.yml`, tables generated from config |
| Raw JSON in ADLS, watermark-stamped paths | UC Volume, timestamped file names |
| Per-pipeline watermark tables | pipeline-managed Auto Loader / streaming state |
| Landing table → typed delta → SCD-2 by `LineHash` | bronze → silver_clean (expectations) → AUTO CDC SCD-2 |
| Failed extract recorded as `'F'`, run continues | rows quarantined with reason, run continues |
| Hand-written orchestration across 16 pipelines | 1 job (3 tasks) + 1 declarative pipeline |
| Operation / error log tables | `ops.run_log`, `ops.ingestion_log`, event-log expectation metrics |
| Weaknesses: no provenance on landing tables, no concurrency guard, manual recovery | `_source_file` everywhere, `max_concurrent_runs: 1`, full refresh / re-trigger |
