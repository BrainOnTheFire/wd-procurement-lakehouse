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
| **Data generator** (job `generate_data`) | writes day0 / delta files into `ops.landing` and `expected_rejections.json` into `ops.manifests`; plain Python (stdlib + pyarrow), no Spark | anything downstream |
| **Pipeline** | bronze → silver → gold, incremental state (checkpoints), data-quality expectations, quarantine tables, SCD-1/SCD-2 | run bookkeeping, cross-run reports |
| **Job** | trigger, task order, conditions, retries, `max_concurrent_runs: 1`, notifications | data transformations |
| **`reconcile` task** (Python) | per-file reconciliation, `ops.ingestion_log`, `ops.run_log`, reading expectation metrics from the pipeline **event log**; fails the job on mismatch | modifying business tables |

Rule of thumb: **anything that transforms business data lives in the pipeline; anything that observes
or reports on a run lives in Python tasks.**

## 3. Unity Catalog layout

| Object | Name (prod target) | Purpose |
|---|---|---|
| Catalog | `${catalog}` (bundle variable; default = `procurement`, a dedicated catalog) | holds all project schemas; shared by `dev` and `prod` |
| Schemas | `bronze`, `silver`, `gold`, `ops` | pipeline publishes to bronze/silver/gold; Python tasks own `ops` |
| Volume | `ops.landing` | incoming files: `landing/<source>/<source>_<yyyyMMdd_HHmmss>.<ext>` |
| Volume | `ops.manifests` | generator manifests: `manifests/<run>/expected_rejections.json` |

Manifests have their own Volume because the file arrival trigger watches `ops.landing`: writing a
manifest must not start a job run.

Checkpoints and schema locations are managed by the pipeline — no checkpoint Volume needed.

The `setup` job creates the catalog, the schemas, both Volumes and the `run_log` and `ingestion_log`
tables, each only if missing, so running it again changes nothing. It does not migrate an existing
table. `CREATE CATALOG` from the serverless job worked on Free Edition (checked 2026-11-27). If a
workspace refuses it, the catalog is created once in Catalog Explorer and the job is run again.

**Environments.** Free Edition = one workspace, so `dev` and `prod` are **bundle targets** that differ by
schema prefix (`dev_bronze`, … vs `bronze`, …) and by pipeline/job names (the bundle's development
mode adds a `[dev <user>]` prefix).

## 4. Metadata-driven pipeline

One config file `conf/sources.yml` describes every source. The pipeline source code **loops over the
config and generates tables**, so adding a source = adding a config block + a generator:

```yaml
supplier:
  format: csv                        # csv | json | xml | parquet
  reader_options: {header: true}
  schema: "supplier_id STRING, supplier_name STRING, ..."   # explicit, no inference
  rename: {}                         # optional: bronze path → silver column (see below)
  keys: [supplier_id]
  load_type: scd2                    # scd2 | scd1 | snapshot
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

`schema` describes what bronze reads, so it uses the names found in the files. All other column
names (`keys`, `sequence_by`, `track_history_columns`, `foreign_keys`, `rules`) are **silver**
names. Where the two differ, `rename` maps one to the other: XML element names, and nested fields
that silver flattens:

```yaml
  rename: {address.line1: address_line1, address.postal_code: postal_code}
```

Bronze does not apply `rename`: it keeps the original names and nesting. The config loader uses it
to validate column references; silver applies it (stage 4 onwards). A struct whose fields are all
renamed has no silver column of its own, and fields inside an array cannot be renamed. Keys and
references of purchase order lines are added to the config in stage 6, `rules` in stage 4.

## 5. Layers inside the pipeline

### bronze — raw, append-only
- Streaming table per source; Auto Loader (`cloudFiles`) with explicit schema and `_rescued_data`.
- **Text formats are read as strings:** every scalar column of a CSV, JSON or XML source is declared
  `STRING` (nested objects and arrays keep their shape, with `STRING` leaves). A malformed value therefore
  reaches bronze exactly as it was sent; typing happens in silver. Parquet keeps its own types.
- The schema is fixed (`cloudFiles.schemaEvolutionMode: none`); what does not match it goes to
  `_rescued_data`. Schema locations and checkpoints are left to the pipeline, and new files are found
  by directory listing (the default).
- Format options: CSV `header` and `escape: '"'` (quotes are doubled inside a quoted value);
  `location` and `cost_center` are JSON arrays (`multiLine`); `purchase_order` is JSON Lines.
- **CSV columns are matched by header name,** not by position (checked on `dev`, 2026-11-27, with
  the options above; `enforceSchema` is not set). A `supplier` file without `supplier_id`, its
  first column, gave `NULL` in `supplier_id` and left the other values in place
  ([query](../tests/integration/stage3_csv_header_check.sql)). Stage 4 can rely on this: such rows
  are `NULL_KEY`. `_rescued_data` stayed `NULL`, so it does not reveal a missing column; the
  file-level `MISSING_COLUMN` check (§6) needs another signal. Reordered columns were not tested.
- Metadata columns: `_source_file` (`_metadata.file_path`), `_file_modification_time` (`_metadata.file_modification_time`), `_ingested_at`.
- Nested JSON (purchase orders) and XML (invoices, `rowTag = Invoice`) stored as read; flattening in silver.

### silver — validated, typed, versioned
**Typing:** columns are converted with `try_cast`. A `NULL` result from a non-empty value is
`BAD_TYPE`; an empty value is a missing value (`NULL_KEY` / `NULL_REQUIRED`). `BAD_TYPE` is evaluated
before the rules that use the typed value, so one bad value gives one reason.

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
| `scd1` | exchange_rate, invoice_payment | `AUTO CDC … STORED AS SCD TYPE 1` on the business key, `SEQUENCE BY _file_modification_time` (these sources have no `updated_at`; a later file wins) |
| `snapshot` | currency, payment_terms | small lookups; latest file wins (AUTO CDC SCD-1 on key, `SEQUENCE BY _file_modification_time`) |

**Duplicates:** every silver table is loaded by `AUTO CDC`, so it is the only deduplication
mechanism. An exact duplicate row is not a quality failure: it passes the rules, and `AUTO CDC`
keeps one row per key (and version). Both copies carry the same sequence value; that this gives
exactly one row is to be verified on Databricks when each flow is built (stages 4–6).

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
| `ingestion_log` | file | `job_run_id, source, file, rows_bronze, rows_silver_clean, rows_quarantined, rows_deduped, status (LOADED / PARTIAL / REJECTED)` |
| `expectation_metrics` | run × table × rule | taken from the pipeline **event log** (`event_log()` TVF): passed / failed counts per expectation |

Column types of `run_log` and `ingestion_log`: `job_run_id` and the `rows_*` counts are `BIGINT`,
`started_at` and `finished_at` are `TIMESTAMP`, all other columns are `STRING`. Both are created by
the `setup` job; `expectation_metrics` is added in stage 8.

**Reconciliation rule:** for every file processed in this run,
`rows_bronze = rows_silver_clean + rows_quarantined`. Mismatch → task fails → `notify_on_failure` runs.
`rows_silver_clean` counts the rows of `silver_<source>_clean`, **before** deduplication.
`rows_deduped` is reported separately and is not part of the equation: it is `rows_silver_clean` minus
the number of distinct keys among those rows. `PARTIAL` means that some rows were quarantined.

**File-level problems** are detected here too. A file is marked `REJECTED` only for a file-level
defect: **empty file** (no bronze rows, so the check must start from the files in the Volume),
**missing required column**, or **schema drift** (`data_model.md` §5.1). Bad rows are always
quarantined one by one; their number or share never rejects a file.

`reconcile` does not modify business tables, so `REJECTED` records and reports a bad file but does not
remove rows that already passed the row rules. In a file without a key column every row is
quarantined (`NULL_KEY`). How to treat a file that lacks another required column is decided with
the stage 4 rules and stage 8.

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
| Limited outbound internet | generator uses the stdlib + pyarrow only; no downloads at runtime |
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
