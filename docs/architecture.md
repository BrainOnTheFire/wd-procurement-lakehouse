# Architecture

> Pet project: incremental lakehouse for a synthetic **procurement** domain on **Databricks Free Edition**.
> Loosely modelled on patterns from a real-world Workday → Azure Data Factory integration
> (metadata-driven ingestion, raw landing, SCD-2, per-run logging) — re-designed for Databricks.
> All data is synthetic. No real schemas, names or connection details are used.

## 1. Flow at a glance

```mermaid
graph LR
  GEN["Data generator<br/>(Python, seeded)"] -->|"day0 / delta files"| LAND[("UC Volume<br/>ops.landing/&lt;source&gt;/")]
  LAND -->|"file arrival trigger"| JOB["Job: procurement_ingest"]
  JOB --> B["bronze<br/>Auto Loader, append-only"]
  B --> S["silver<br/>checks → SCD-2 / MERGE"]
  S --> G["gold<br/>marts"]
  S -->|"bad rows"| Q[("ops.quarantine")]
  B & S & G -->|"metrics"| L[("ops.ingestion_log<br/>ops.run_log")]
```

1. The generator writes files into a Unity Catalog Volume, one sub-folder per source.
2. A **file arrival trigger** on `ops.landing/` starts the job (debounced, so a batch of files = one run).
3. **bronze** — Auto Loader (`availableNow`) picks up only new files, stores them as-is plus metadata.
4. **silver** — validation, typing, then **SCD-2** for dimensions/reference data and **MERGE (SCD-1)** for facts.
   Rejected rows go to `ops.quarantine` with a reason code.
5. **gold** — business marts rebuilt from silver.
6. Every task writes metrics to `ops.ingestion_log` / `ops.run_log`.

## 2. Unity Catalog layout

| Object | Name (prod target) | Purpose |
|---|---|---|
| Catalog | `${catalog}` (bundle variable) | one catalog for the project |
| Schemas | `bronze`, `silver`, `gold`, `ops` | medallion layers + operational tables |
| Volume | `ops.landing` | incoming files: `landing/<source>/<source>_<yyyyMMdd_HHmmss>.<ext>` |
| Volume | `ops.checkpoints` | Auto Loader schema locations + streaming checkpoints |
| Volume | `ops.archive` *(optional)* | processed files moved by `cloudFiles.cleanSource` |

**Environments.** Free Edition = one workspace, so `dev` and `prod` are **bundle targets** that differ by
schema prefix (`dev_bronze`, … vs `bronze`, …). Same code, different names — driven by bundle variables.

## 3. Metadata-driven ingestion

One config file `conf/sources.yml` describes every source. Code never hard-codes a table:

```yaml
supplier:
  format: csv              # csv | json | xml | parquet
  reader_options: {header: true}
  schema: "supplier_id STRING, supplier_name STRING, ..."   # explicit, no inference
  business_key: [supplier_id]
  load_type: scd2          # scd2 | merge | append | overwrite
  scd2_hash_columns: [supplier_name, status, payment_terms_code, ...]
  effective_from: updated_at
  checks: [not_null(supplier_id), enum(status, [ACTIVE, ON_HOLD, INACTIVE]), fk(payment_terms_code, payment_terms)]
```

Adding a source = adding a config block + a generator, not a new pipeline. (Same idea as the
registry table that drove routing in the original integration.)

## 4. Layers

### bronze — raw, append-only
- Auto Loader `cloudFiles` per source, explicit schema, `_rescued_data` enabled.
- Metadata columns: `_source_file`, `_file_modification_time`, `_ingested_at`, `_run_id`.
- **File-level checks** before accepting a file: not empty; required columns present; `_rescued_data`
  share below threshold. A failed file is logged as `REJECTED` in `ops.ingestion_log` and its rows are not
  passed downstream.
- Nested JSON (purchase orders) and XML (invoices) are stored raw; flattening happens in silver.

### silver — validated, typed, versioned
- Reads bronze **incrementally** (Delta streaming `availableNow` + `foreachBatch`) — the checkpoint is the
  incremental watermark; no hand-written watermark table is needed.
- Row-level checks are pure functions `df → (valid_df, rejected_df)`; rejected rows get `reason_code`
  and go to `ops.quarantine`.
- Load patterns:

| Pattern | Used for | How |
|---|---|---|
| `scd2` | location, spend_category, supplier, cost_center | hash of tracked columns; changed → close current row (`valid_to`, `is_current=false`) + insert new; unchanged → skip |
| `merge` | purchase_order, purchase_order_line, supplier_invoice | MERGE on business key, update only if `updated_at` is newer (late/out-of-order safe) |
| `append` (+dedupe) | invoice_payment, exchange_rate | insert new keys only |
| `overwrite` | currency, payment_terms | small static lookups |

### gold — marts
- `fct_spend` — invoice lines joined to supplier/cost center **as of invoice date** (point-in-time join on
  SCD-2), amounts converted to USD via `exchange_rate`.
- `supplier_payment_performance` — days-to-pay, on-time % vs payment terms.
- `spend_by_category_month` — spend rolled up through the category hierarchy.
- Rebuilt fully each run (data is small; keeps logic simple and idempotent).

## 5. Operational tables (`ops`)

| Table | Grain | Key columns |
|---|---|---|
| `run_log` | one row per job run × task | `run_id, task, started_at, finished_at, status, error_message` |
| `ingestion_log` | one row per file × layer | `run_id, source, file, layer, rows_in, rows_valid, rows_rejected, status (LOADED / REJECTED / PARTIAL)` |
| `quarantine` | one row per rejected record | `run_id, source, file, business_key, reason_code, reason_detail, record_json, quarantined_at` |

**Reconciliation check** (end of run): for every file, `rows_in(bronze) = rows_valid(silver) + rows_rejected`.
A mismatch fails the run.

## 6. Re-runs and idempotency

- Re-running the job does not re-process files: Auto Loader and streaming checkpoints track what was read.
- Re-dropping the same file name is ignored; a corrected file is a new file name (timestamp).
- SCD-2 is hash-based, so re-applying the same data creates no new versions.
- Full rebuild of a source = reset its checkpoint + truncate its silver table (documented runbook step).

## 7. Free Edition constraints and how the design respects them

| Constraint | Impact |
|---|---|
| Serverless only | Jobs use serverless compute; no cluster config in the bundle |
| ≤ 5 concurrent job tasks | job DAG keeps ≤ 4 parallel tasks; `for_each` tasks with `concurrency ≤ 4` |
| One active pipeline per type | main path uses **Jobs + PySpark**, not Lakeflow pipelines |
| Limited outbound internet | generator needs no external downloads (stdlib + PySpark only) |
| Fair-usage quota | volumes sized for demo (see data_model.md), `small` scale for tests |
| Single workspace | dev/prod via bundle targets + schema prefix |

## 8. Mapping to the original integration (for interviews)

| Original (ADF + SQL Server) | Here (Databricks) |
|---|---|
| Registry table decides routing (`EtlRunType`) | `conf/sources.yml` |
| Raw JSON in ADLS, watermark-stamped paths | UC Volume, timestamped file names |
| Per-pipeline watermark table | Auto Loader / streaming checkpoints |
| Landing table → typed delta → SCD-2 by `LineHash` | bronze → silver checks → SCD-2 by `row_hash` |
| Failed extract recorded as `'F'`, run continues | file `REJECTED` / rows quarantined, run continues |
| Operation/error log tables | `ops.run_log`, `ops.ingestion_log`, `ops.quarantine` |
| Known weaknesses: no provenance on landing tables, no concurrency guard, manual recovery | `_source_file` / `_run_id` everywhere, job `max_concurrent_runs: 1`, checkpoint-based re-runs |
