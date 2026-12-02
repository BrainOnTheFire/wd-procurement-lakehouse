# Architecture

> Pet project: incremental lakehouse for a synthetic **procurement** domain on **Databricks Free Edition**.
> Inspired by a typical HR/ERP → cloud data integration
> (metadata-driven ingestion, raw landing, SCD-2, per-run logging), designed for Databricks.
> All data is synthetic. No real schemas, names or connection details are used.

## 1. Design in one picture — two levels

The solution is a **hybrid**: a **Job** orchestrates, a **Lakeflow Declarative Pipeline** moves data.

**Level 1 — Job `procurement_ingest`** (what runs, in which order, under which conditions)

```mermaid
graph LR
  T["file arrival trigger<br/>ops.landing/"] --> P["1. ingest_pipeline<br/>(pipeline task)"]
  P --> R["2. reconcile<br/>(Python)<br/>run_if: ALL_DONE"]
  P --> N["3. notify_on_failure<br/>(Python)<br/>run_if: AT_LEAST_ONE_FAILED"]
  R --> N
```

Defined in [jobs.yml](../resources/jobs.yml).

- **Trigger:** it watches `ops.landing/` with its subfolders and starts a run after 60 seconds
  without new files (`wait_after_last_change_seconds`, the smallest value allowed), because
  `generate_data` writes one file after another.
- **Paused by default on `dev` and `prod`**, to save quota: otherwise every file in `landing`
  starts a run, and both targets use the quota of one workspace. `pause_status` is the bundle
  variable `ingest_trigger_pause_status` ([databricks.yml](../databricks.yml)), `PAUSED` by
  default; no target overrides it. For a demo or a test, deploy with the trigger on; the next
  deploy without `--var` pauses it again:

  ```bash
  databricks bundle deploy -t dev --var ingest_trigger_pause_status=UNPAUSED
  ```

  The job sets `pause_status` itself, which wins over what development mode does to triggers, so
  the variable also works on `dev`. A run started by hand works whether paused or not.
- **The cost on `prod`:** reacting to arriving files is what the job is for, but there too it does
  so only after such a deploy. A run started by hand is exactly one run, as long as nothing writes
  to the landing Volume while the trigger is on. For `prod`,
  [CD](#continuous-deployment) can be started by hand with the trigger on.
- **Run status:** Databricks judges a job run by its
  [leaf tasks](https://docs.databricks.com/aws/en/jobs/monitor). If `notify_on_failure`
  succeeded after a failed task, the run would be "Succeeded with failures", which
  [counts as success for notifications](https://docs.databricks.com/aws/en/jobs/notifications).
  So **the task fails on purpose**, after it has logged a summary.
- **Both dependencies:** `notify_on_failure` depends on `ingest_pipeline` too. The documentation
  does not say whether `run_if` looks further than the listed dependencies. `reconcile` also
  fails after a failed pipeline update, so either one is enough to start the notification.
- **Email:** the Python task sends nothing. The email is the job's
  `email_notifications.on_failure`, to the user who deployed the bundle
  (`${workspace.current_user.userName}`), so no address is in the repository. It is delivered on
  Free Edition ([checked on `dev`](#checked-on-dev-2026-11-28)).
- **Retries:** the two Python tasks have none (`max_retries: 0`,
  `disable_auto_optimization: true`). The pipeline task keeps the defaults.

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
| **Pipeline** | bronze → silver → gold, incremental state (checkpoints), data-quality expectations, quarantine tables, SCD-1/SCD-2, the record of its own package (`ops.pipeline_package`) | run bookkeeping, cross-run reports |
| **Job** | trigger, task order, conditions, retries, `max_concurrent_runs: 1`, notifications | data transformations |
| **`reconcile` task** (Python) | per-file reconciliation, `ops.ingestion_log`, `ops.run_log`, reading expectation metrics from the pipeline **event log**; fails on a mismatch, a rejected file or a failed pipeline update | modifying business tables |
| **`notify_on_failure` task** (Python) | its `ops.run_log` row; fails on purpose so that the run fails and the job sends its email | sending anything itself |
| **Job `smoke`** (Python) | read-only [health checks](#smoke-checks) of a deployed target, run by hand or by CD | writing any table |

Rule of thumb: **anything that transforms business data lives in the pipeline; anything that observes
or reports on a run lives in Python tasks.**

## 3. Unity Catalog layout

| Object | Name (prod target) | Purpose |
|---|---|---|
| Catalog | `${catalog}` (bundle variable; default = `procurement`, a dedicated catalog) | holds all project schemas; shared by `dev` and `prod` |
| Schemas | `bronze`, `silver`, `gold`, `ops` | pipeline publishes to bronze/silver/gold; Python tasks own `ops`, except `pipeline_package`, which the pipeline publishes |
| Volume | `ops.landing` | incoming files: `landing/<source>/<source>_<yyyyMMdd_HHmmss>.<ext>` |
| Volume | `ops.manifests` | generator manifests: `manifests/<run>/expected_rejections.json` |

Manifests have their own Volume because the file arrival trigger watches `ops.landing`: writing a
manifest must not start a job run.

Checkpoints and schema locations are managed by the pipeline — no checkpoint Volume needed.

The `setup` job creates the catalog, the schemas, both Volumes and the `run_log`, `ingestion_log`
and `expectation_metrics` tables, each only if missing, so running it again changes nothing. It does
not migrate an existing table: stage 8 added `ingestion_log.reject_reason`, which an older table
needs through a one-off `ALTER TABLE <ops>.ingestion_log ADD COLUMNS (reject_reason STRING)`
(done on `dev` on 2026-11-28, while the table was empty). `CREATE CATALOG` from the serverless job worked on Free Edition (checked 2026-11-27). If a
workspace refuses it, the catalog is created once in Catalog Explorer and the job is run again.

**Environments.** Free Edition = one workspace, so `dev` and `prod` are **bundle targets** that differ by
schema prefix (`dev_bronze`, … vs `bronze`, …) and by pipeline/job names (the bundle's development
mode adds a `[dev <user>]` prefix).

**No pipeline development mode.** The bundle's development mode would also switch on the pipeline's
development mode, so the `dev` target overrides it (`presets.pipelines_development: false` in
[databricks.yml](../databricks.yml)); the other development presets stay. Checked on `dev`
(2026-11-28, CLI 1.28.0) with a temporary one-row view that reported which package code ran:

| Pipeline development mode | Deployed change | Compute | Code that ran |
|---|---|---|---|
| on | first update (A) | new | A |
| on | package code (B) | same | A, stale |
| on | package code (C) | same | A, stale |
| on | C, plus a new wheel version and file name | same | A, stale |
| off | package code (D) | new | D |
| off | package code (E), about 3 minutes after D | new again | E |

- **Observed:** on warm development compute, every update ran the package installed by the first
  one. Each update had a new Python process and a new environment folder, yet the installed files
  were the old ones, so it was not a module cached in memory. A new wheel path and version in the
  pipeline settings did not help.
- **Not known:** how Databricks prepares that environment. That changes to other dependencies would
  be ignored too is an inference; it was not tested.
- **Cost:** each update gets new compute. The two updates took 148 s and 158 s from creation to
  completion, against 103–114 s for the three updates on warm compute (164 s for the first one,
  which also started compute). These are single measurements on a small data set.
- **Documented run behavior:** Databricks describes an "automatic retry and restart" behavior in
  which compute shuts down right after the run and certain errors are retried, so a failure can
  take longer to surface and use more quota ([docs](https://docs.databricks.com/aws/en/ldp/updates)).
  The page assigns it by how an update is started (Jobs, API) and does not use the term
  "development mode", so linking it to this setting is an inference. No retry was observed here.
- **CLI detail:** `dynamic_version` gives the jobs a wheel with a new version on every deploy, but
  CLI 1.28.0 does not apply it to a pipeline's `environment.dependencies`
  ([source](https://github.com/databricks/cli/blob/v1.28.0/bundle/libraries/switch_to_patched_wheels.go)),
  so the pipeline always installs `procurement-0.1.0-py3-none-any.whl`. New compute installed the
  current contents of that path in both checks.
- **Alternative, not tested:** drop the wheel from the pipeline and import `procurement` from the
  workspace files that a deploy syncs. It might keep development mode and warm compute. The
  pipeline would have to add the source path and list the package dependencies itself, and whether
  changed imports are picked up on warm compute would need the same check.

The [package record and check](#package-record-and-check) would show it if old code ran again.

### Tags

Plain Unity Catalog tags and resource tags, for discovery, governance marking and cost
attribution. **They are metadata only: they mask nothing and restrict nothing.**

| On | Key = value | Set by |
|---|---|---|
| each schema | `layer` = `bronze`, `silver`, `gold` or `ops` (the schema name without the prefix: `dev_silver` is `silver`), `domain` = `procurement` | the `setup` job |
| each streaming table and materialized view of those schemas | `layer` = the same | the `apply_tags` task |
| a column named in `pii_columns` of [sources.yml](../conf/sources.yml) | `pii` = `email`, `tax_id` or `person_name` | the `apply_tags` task |
| every job and the pipeline (resource tags) | `project`, `env` (the target), `owner` (the deploying user, from `presets.tags` in [databricks.yml](../databricks.yml)) | the bundle |

Which columns carry `pii`: [data_model.md, section 8](data_model.md#8-tags). The kinds are a fixed
set in [config.py](../src/procurement/config.py) (`PII_KINDS`), and config validation rejects any
other value and any column that silver does not have.

**How tags get onto pipeline tables.** `CREATE MATERIALIZED VIEW`, `@dp.materialized_view` and the
streaming table definitions have no tags clause or parameter (only `COMMENT`, `TBLPROPERTIES` and
a few more), so tags are set afterwards with `ALTER ... SET TAGS`. Checked on `dev` (2026-12-02):
- `ALTER` is accepted on a streaming table, an `AUTO CDC` table, a materialized view and on a
  column of each.
- The tags were still there after an update without changes, after a full refresh of `fct_spend`
  only, and after an update that loaded a new delta (new `supplier` versions).
- Not tried: a definition change that recreates a table. Every `apply_tags` run would set the
  tags again.

**Desired state, not add-only.** [tags.py](../src/procurement/ops/tags.py) builds the desired tags
from the objects that exist and the configuration, reads the current tags **of our keys** (`layer`,
`domain`, `pii`) from `information_schema.schema_tags`, `table_tags` and `column_tags`, and runs
only the difference: `UNSET` for a tag that is no longer wanted, `SET` for a missing one or one
with another value. Tags with other keys are never touched, and neither are tables that are not
the pipeline's. A second run issues no statement. Pure functions decide
([unit tests](../tests/unit/ops/test_tags.py), also against a fake catalog that applies the
statements it is given). On `dev`, against the real catalog, with planted tags: a wrong `layer`
was corrected, a stray `pii` on another column was unset, a wrong kind was corrected, tags with
other keys stayed, and the next run issued nothing. `setup` set the 4 schema tags and the first `apply_tags` run 60 more (45 tables, 15 columns); a
second `setup` run and a second ingest run, with a pipeline update, issued none. The SQL checks are in
[stage9b_tags_checks.sql](../tests/integration/stage9b_tags_checks.sql).

**What is tagged, and what is not.**
- `layer` goes on streaming tables and materialized views only. The `__materialization_*` tables
  in each schema are the pipeline's internal storage and are left alone. The three tables that
  `setup` creates in `ops` (`run_log`, `ingestion_log`, `expectation_metrics`) have the schema tag
  only.
- `pii` goes on a configured column in the three silver tables that hold the same data: the final
  table, `silver_<source>_clean` and `quarantine_<source>`. A gold column of the same name is
  tagged too; none of the configured columns reaches gold today.
- **Bronze is not tagged yet.** It is the raw layer, and `cost_center` has its owner in a nested
  `owner` struct, whose fields cannot be tagged on their own. Bronze keeps the personal data
  without a mark. Until the flat bronze columns are tagged (a follow-up in
  [PLAN.md](../PLAN.md)), bronze relies on access grants: it is meant for engineers only. This
  project sets no grants itself, so that is a rule of the workspace, not something the code
  enforces.

**Job wiring.** `apply_tags` is a task of `procurement_ingest` that depends on `ingest_pipeline`
with the default condition, so it runs only after a successful update. It is a leaf of the task
graph, so if it fails, the run is `FAILED` and the job's failure email goes out; the pipeline and
`reconcile` results of that run stay valid, and `notify_on_failure` is not involved (it watches the
update and `reconcile` only). Checked on `dev`: with a wrong sources path, only that task failed
and the run state was `FAILED`; the email was not looked at. A failed statement does not stop the
others: they run, and the failures are raised together at the end.
How to repair it: [runbook](runbook.md#a-failed-apply_tags-task).

**Resource tags.** `presets.tags` of each target puts `project`, `env` and `owner` on all four
jobs and the pipeline. The values are the same on `dev` and `prod` except `env`. `owner` is
`${workspace.current_user.short_name}`, resolved at deploy time, so no name is in the repository.
Development mode adds a tag `dev` by itself. Seen on the deployed `dev` resources (2026-12-02):
`dev`, `env`, `owner`, `project` on each. Per the CLI schema, these tags are forwarded to the
compute as cluster tags, with at most 25 per job or pipeline.

**Turning masking on later (not built).** The `pii` tags are **plain tags, so they would not drive
an ABAC policy as they are.** Column mask policies match governed tags. Masking needs, in this order:
1. Create `pii` as a **governed tag** (a tag policy, at account level) whose allowed values are
   exactly `PII_KINDS`: `email`, `tax_id`, `person_name`. Then setting `pii` needs the `ASSIGN`
   permission on it, so the identity that runs `apply_tags` must have it, and a value outside the
   list is rejected. Whether the plain `pii` tags that exist then become governed was not tried.
2. A masking function per kind, in Unity Catalog, for example
   `CREATE FUNCTION mask_email(v STRING) RETURNS STRING RETURN regexp_replace(v, '^[^@]+', '***')`.
3. A policy on the catalog or a schema:

```sql
CREATE POLICY mask_pii_email ON SCHEMA procurement.silver
  COLUMN MASK procurement.silver.mask_email TO `analysts` EXCEPT `admins`
  FOR TABLES MATCH COLUMNS has_tag_value('pii', 'email') AS c ON COLUMN c;
```

**Free Edition (checked 2026-12-02, in a scratch schema that was removed afterwards):** governed
tags and ABAC column masking are available. A governed tag with a throwaway key (not `pii`) was
created through the tag policy API; a value outside its list was rejected
(`UC_TAG_POLICY_VALUE_NOT_ALLOWED`); and a policy with `has_tag_value` and a masking function
turned `anna@example.com` into `***@example.com` for a query by the owner. The project does not
use them.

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
  load_type: scd2                    # scd2 | scd1
  sequence_by: updated_at
  track_history_columns: [supplier_name, status, payment_terms_code, ...]
  types: {updated_at: TIMESTAMP}     # optional: silver casts these text columns with try_cast
  optional_columns: []               # may be empty; every other column is required
  rules:                             # BAD_ENUM / OUT_OF_RANGE / RULE_VIOLATION → SQL predicate on silver columns
    BAD_ENUM:     "status IN ('ACTIVE','ON_HOLD','INACTIVE')"
  foreign_keys:                      # checked via a left join before the split (expectations can't run subqueries)
    payment_terms_code: payment_terms
    spend_category_id:  spend_category
```

(A common pattern: a registry table drives routing.)

`schema` describes what bronze reads, so it uses the names found in the files. All other column
names (`keys`, `sequence_by`, `track_history_columns`, `foreign_keys`, `rules`) are **silver**
names. Where the two differ, `rename` maps one to the other: XML element names, and nested fields
that silver flattens:

```yaml
  rename: {address.line1: address_line1, address.postal_code: postal_code}
```

Bronze does not apply `rename`: it keeps the original names and nesting. The config loader uses it
to validate column references; silver applies it (stage 4 onwards). A struct whose fields are all
renamed has no silver column of its own, and fields inside an array cannot be renamed.

**Lines.** A `lines` block turns an `ARRAY<STRUCT<...>>` column of a text source into a table of
its own; so far only purchase orders have one. It names the array `column`, the silver `table`,
the `keys` of a line within its record, and the lines' own `types`, `rules` and `foreign_keys`.
`total` adds a header column that is the sum of a line column. Every line column is required.
A line rule sees one line, called `line`:

```yaml
  lines:
    column: lines
    table: purchase_order_line
    keys: [line_no]
    types: {line_no: INT, quantity: "DECIMAL(12,2)", ...}
    rules: {OUT_OF_RANGE: "line.quantity > 0 AND line.unit_price > 0"}
    foreign_keys: {spend_category_id: spend_category}
    total: {column: total_amount, of: line_amount, type: "DECIMAL(18,2)"}
```

**Quality settings.** `types` lists the text columns that silver casts (`INT`, `BIGINT`, `BOOLEAN`,
`DATE`, `TIMESTAMP`, `DECIMAL(p,s)`); a column without an entry keeps its bronze type, and Parquet
sources take no `types`. Columns are required unless listed in `optional_columns`, so a forgotten
setting makes the checks stricter; keys and `sequence_by` cannot be optional. `rules` maps
`BAD_ENUM`, `OUT_OF_RANGE` or `RULE_VIOLATION` to one predicate (join several conditions of the
same kind with `AND`). `NULL_KEY`, `BAD_TYPE`, `NULL_REQUIRED` and `UNKNOWN_FK` are generated
from `keys`, `types`, `optional_columns` and `foreign_keys`. A referenced source must have a
single-column key. A source gets these settings in the stage that builds its silver table:
`currency`, `payment_terms` and `exchange_rate` in stage 4, the four SCD-2 dimensions in stage 5,
the facts in stage 6.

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
  file-level `MISSING_COLUMN` check uses the row checks instead (§6). Reordered columns were not
  tested.
- Metadata columns: `_source_file` (`_metadata.file_path`), `_file_modification_time` (`_metadata.file_modification_time`), `_ingested_at`.
- Nested JSON (purchase orders) and XML (invoices, `rowTag = Invoice`) stored as read; flattening in silver.

### silver — validated, typed, versioned
**Typing:** `rename` is applied (nested fields are flattened) and the columns in `types` are
converted with `try_cast`. A `NULL` result from a non-empty value is `BAD_TYPE`; an empty or blank
value is a missing value (`NULL_KEY` / `NULL_REQUIRED`) and is `NULL` in silver. Other text is not
changed. `try_cast` follows Spark's parsing, which also accepts some short forms (for example
`2026-03` as a date).

**Quality split (the quarantine pattern):** first a temporary view `validation_<source>` types each
row, keeps the values as read in a `_raw` struct, and left-joins the **distinct** keys of every
referenced silver table into an `fk_ok_<column>` flag (→ reason `UNKNOWN_FK`; an empty reference
passes and is left to the null checks). A reference of a source to itself is the exception (below).
A reference to an SCD-2 table reads its current versions only (`__END_AT IS NULL`). Nothing is ever
deleted, so every key has a current version and the filter does not change the result; it states
the intent and reads fewer rows. [rules.py](../src/procurement/rules.py) then builds the checks, which produce two
outputs:
- `silver_<source>_clean` — streaming table with `@dp.expect_all_or_drop(checks)`; only valid rows.
  An expectation can only use columns of its own table, so this table also holds `_raw` and the
  `fk_ok_*` flags. `AUTO CDC` leaves them out of the silver table (`except_column_list`, which also
  drops `_file_modification_time` and `_rescued_data`).
- `quarantine_<source>` — streaming table with the **inverted** checks: the values as read (silver
  names, untyped), `reason_code`, `reason_detail`, `_source_file`, `_file_modification_time`,
  `_ingested_at`, `_rescued_data`. Expectations alone drop rows silently — this keeps them.

Every check is true or false, never `NULL`, and quarantine takes `NOT (all checks)`, so each row
lands in exactly one of the two. Null checks and `BAD_TYPE` test the value as read; a configured
rule that evaluates to `NULL` passes. The order is `NULL_KEY`, `BAD_TYPE`, `NULL_REQUIRED`, the
configured rules (file order), `UNKNOWN_FK`; `reason_code` is the first failure. `reason_detail`
lists **all** failures, separated by `; `: `CODE:column` for generated checks and
`CODE (predicate)` for configured ones. Key columns get `NULL_KEY` only, not `NULL_REQUIRED`.

Reading the referenced silver table also makes it an upstream dataset of the view. On `dev`
(2026-11-27) all 4380 day-0 rows of `exchange_rate` passed the check against `currency`.

A row is checked once, when it is first processed. A row quarantined as `UNKNOWN_FK` stays there
if the referenced record arrives later (PLAN.md, D4).

**Invoices and rejected purchase orders:** `supplier_invoice.po_id` is checked against silver
`purchase_order`, like every reference to another source. A purchase order that was only ever
rejected is not there, so its invoices are quarantined as `UNKNOWN_FK`. The cost: **one bad PO
line also keeps the valid invoices of that PO out of silver and gold, and they stay out when a
corrected PO arrives later** (D4). The gain: every `po_id` in silver `supplier_invoice` has its
PO. If an accepted PO gets a rejected update, silver keeps the last valid version and its invoices
pass. The alternative, the distinct `po_id` of bronze (as for self-references), would keep such
invoices but let them point to a PO that silver does not have; there is no cycle here that would
force it. The generator never lets an invoice reference a rejected PO (checked through delta 30),
so only a [local test](../tests/unit/test_rules_spark.py) covers this case.

**Lines are checked before the explode.** Bronze has one row per purchase order, with its lines in
an array, so the split above moves the header and all lines together, without any streaming
aggregation or state:
- `quarantine_purchase_order` has one row per rejected PO, with all lines nested as received.
  There is no quarantine table for lines.
- A line check needs a lambda over the array. The validation view computes each one into a boolean
  flag column (`line_ok_<check>`, `fk_ok_lines_<column>`), and expectations and the quarantine
  filter read only those flags: no expectation contains a lambda. The silver tables leave the
  flags out.
- A line is inside an array, so its foreign key cannot be joined. All current keys of the
  referenced table are collected into one array (`collect_set`, one row) and cross joined to every
  record. The row exists for an empty table too, so no record is lost. On `dev` (2026-11-28)
  Lakeflow updated `spend_category` before the view that reads it this way.
- Each check keeps its place in the order above; within a group the header comes before the lines.
  Details look like `BAD_TYPE:lines.quantity` and `OUT_OF_RANGE (lines: <predicate>)`.
- A PO without lines fails `NULL_REQUIRED:lines`. Two lines with one `line_no` fail
  `RULE_VIOLATION`, because `AUTO CDC` could not choose between them.

**Self-references:** `spend_category.parent_category_id` and `cost_center.parent_cost_center_id`
reference their own source, so a join to the silver table would make the table depend on itself.
They are checked against the distinct keys of the source's own **bronze** table: every key ever
received, including a parent that arrives in the same file as its child. This is a weaker check
than the one against silver:
- a parent that exists only in a quarantined row counts as known;
- a row that is its own parent, or part of a longer loop of parents, passes;
- after a full refresh of the bronze table, only the keys in the reloaded files are known.

Lakeflow accepts this lookup, although the validation view also reads the same bronze table as a
stream. On `dev` (2026-11-27) all day-0 rows of both sources, whose parents are in the same file,
passed it.

**SCD-2 history:** only a change of a tracked column starts a new version. Any other change
updates the version in place: `__START_AT` stays, while `updated_at`, the other untracked columns,
`_source_file` and `_ingested_at` take the values of the newer record. Untracked columns therefore
have no history of their own. A record that arrives late, with an older `updated_at`, is filed
into the history by that value and does not change the current version. This was checked on `dev`
(2026-11-27) for a stale `supplier` record that arrived in a later pipeline update than the
current version ([query 2](../tests/integration/stage5_scd2_checks.sql)).

**Load patterns:**

| Pattern | Used for | Mechanism |
|---|---|---|
| `scd2` | location, spend_category, supplier, cost_center | `AUTO CDC … STORED AS SCD TYPE 2`, `SEQUENCE BY updated_at`, `TRACK HISTORY ON` the configured columns → `__START_AT` / `__END_AT` |
| `scd1` | purchase_order, purchase_order_line, supplier_invoice | `AUTO CDC … STORED AS SCD TYPE 1`, `SEQUENCE BY updated_at` — out-of-order updates are handled by the engine |
| `scd1` | currency, payment_terms, exchange_rate, invoice_payment | `AUTO CDC … STORED AS SCD TYPE 1` on the business key, `SEQUENCE BY _file_modification_time` (these sources have no `updated_at`; the latest file wins per key, and a key that a later file no longer has stays) |

**Duplicates:** every silver table is loaded by `AUTO CDC`, so it is the only deduplication
mechanism. An exact duplicate row is not a quality failure: it passes the rules, and `AUTO CDC`
keeps one row per key (and version). Both copies carry the same sequence value. That this gives
exactly one row was checked on `dev` for the SCD-1 flow of `exchange_rate` (2026-11-27,
[query 2](../tests/integration/stage4_quality_checks.sql)), the SCD-2 flow of `supplier`
(2026-11-27, [query 6](../tests/integration/stage5_scd2_checks.sql)) and the flows of the facts
(2026-11-28, [queries 4 and 5](../tests/integration/stage6_facts_checks.sql)).

**Out-of-order records (SCD-1):** a stale purchase order or invoice passes the checks and `AUTO
CDC` ignores it, including the lines of a stale PO. Checked on `dev` (2026-11-28) with the delta 3
records, which arrived in a later pipeline update than the versions they are older than
([query 6](../tests/integration/stage6_facts_checks.sql)).

**Purchase orders:** `silver_purchase_order_clean` feeds two flows: the header (without `lines`,
with `total_amount`) and the temporary view `exploded_purchase_order_line`, which `AUTO CDC` loads
into `purchase_order_line` with keys `(po_id, line_no)` and the `updated_at` of the PO. Both come
from the same clean rows, so a PO and its lines are accepted together. `AUTO CDC` upserts lines
and deletes none: a line that a newer version of the PO no longer has would stay in the table. The
generator never removes lines.

### gold — materialized views
- `fct_spend` — invoices joined to supplier / cost center **as of the business date**, amounts in
  USD via `exchange_rate`.
- `supplier_payment_performance` — days-to-pay, on-time % vs payment terms.
- `spend_by_category_month` — spend rolled up through the category hierarchy.

Columns and metric definitions: [data_model.md §6](data_model.md#6-gold-marts).

**Python and SQL in one pipeline.** `fct_spend` is defined in SQL, in
[fct_spend.sql](../src/procurement/pipeline/fct_spend.sql) (`CREATE MATERIALIZED VIEW`), a source
file of the same pipeline next to [gold.py](../src/procurement/pipeline/gold.py). The other two
marts and the two temporary views stay in Python, with their queries as plain SQL in
[marts.py](../src/procurement/pipeline/marts.py). Lakeflow resolves names across the files of a
pipeline: the SQL view reads the Python guard view, and the Python marts read `fct_spend`.
- **Why only one mart:** it is enough to show the mix, and `fct_spend` is the plainest of the
  three (joins, no aggregation), so its SQL reads well on its own. Its query and expectations
  exist only in the `.sql` file.
- **No hardcoded catalog or schema:** the file names tables as
  `${procurement.silver_schema}.supplier_invoice` and `${procurement.gold_schema}.fct_spend`.
  Lakeflow replaces `${key}` with the pipeline `configuration`, the same keys that the Python
  files read with `spark.conf.get`, so `dev` and `prod` run one file.
- **Expectations** are `CONSTRAINT ... EXPECT (...)` without `ON VIOLATION`, so they only warn,
  like `expect_all` before.
- **Local tests:** `CREATE MATERIALIZED VIEW` runs only in a pipeline. The test helper
  [sql_mv.py](../tests/unit/pipeline/sql_mv.py) splits the file at its one line `AS`. The
  header has a fixed layout: it is parsed (name, constraints, comment, clustering keys),
  rendered again and compared with the original, so an unknown clause such as `ON VIOLATION`
  fails the test instead of being skipped. The query is not parsed: the
  [local tests](../tests/unit/test_marts_spark.py) replace the `${...}` parameters and run it,
  with the constraints as the expectations they check. The Python marts run their own SQL from
  `marts.py` in the same tests.

**Liquid clustering.** `fct_spend` is `CLUSTER BY (invoice_date, supplier_id)`. These keys fit
the queries that filter it: a range of invoice dates (a month is a range of days, so
`invoice_month` gains nothing over `invoice_date`), a supplier, or both, as the checks of
SUP-00019 do. The two marts built on it read all of it, so clustering does not make them faster.
- **A demonstration, not a speed-up:** `fct_spend` has a few hundred rows in a few files, and
  there is nothing to skip. The point is the syntax, the check (below) and the choice of keys.
- **Explicit keys, not `CLUSTER BY AUTO`.** AUTO lets predictive optimization choose the keys from
  the query history, and this project has almost none. In production, with real queries, AUTO
  would be the default choice.
- **Checked on `dev` (2026-12-02):** `SHOW TBLPROPERTIES ... ('clusteringColumns')` shows
  `[["invoice_date"],["supplier_id"]]`; `DESCRIBE TABLE EXTENDED` has a section
  `# Clustering Information`. `DESCRIBE DETAIL` does not work on a materialized view ("expects a
  table but ... is a view"). In a spike, `CLUSTER BY AUTO` on a materialized view was accepted
  (`clusterByAuto = true`), with `clusteringColumns = []`: no keys chosen yet.
- **No full refresh needed:** the update after the switch from Python to SQL with clustering
  recomputed `fct_spend` on its own (a changed definition).

**Point-in-time join.** A business date is a `DATE`, `__START_AT` / `__END_AT` are timestamps.
They are compared by day:

```sql
to_date(v.__START_AT) <= business_date
AND (v.__END_AT IS NULL OR business_date < to_date(v.__END_AT))
```

- The supplier is read as of `invoice_date`, the cost center as of the `order_date` of the PO.
- The start day is included, the end day is not. A change applies to the documents of its own
  day, whatever its time (the generator does the same when it sets `due_date`).
- Of two versions that start on one day, the earlier one has an empty range, so at most one
  version matches. `BETWEEN __START_AT AND __END_AT` would not do: both ends are included, so a
  document of a day on which a version changes at midnight would match two versions.
- **No matching version** (a document dated before the first one): the row stays, the columns of
  that dimension are `NULL`, and a warn-only expectation counts it. No other version is used
  instead.
- **Time zone:** the day of a timestamp depends on the session time zone, so the pipeline
  configuration pins `spark.sql.session.timeZone` to `UTC`, as the local tests do, and a guard
  checks it (below).
- **Restatement:** a record that arrives late is filed into the history, so it can change gold
  rows of the days that its version covers. A change with a newer `updated_at` does not affect
  documents of earlier days.

**Warnings.** Gold expectations only warn; no row is dropped. `fct_spend` reports a missing
supplier version, cost center version or exchange rate, and `spend_by_category_month` an amount
without a rate. The payment checks (a payment before its invoice date, or in another currency)
need columns that the payment mart does not have, so they are on the temporary view
`invoice_payment_checks`, one row per payment, which feeds that mart. The event log reports
their counts under the flow of the mart, with the view as `dataset` (checked on `dev`,
2026-11-28). Counts exist only for the updates that refresh the flow, not for a `NO_OP`.

**Time zone guard.** The temporary view `session_time_zone_guard` returns
`current_timezone()` and has the only expectation that fails an update
(`expect_or_fail`, `tz = 'UTC'`). On `dev` (2026-11-28):
- The pipeline applies the setting. Deployed without it, the update failed with
  `{"tz":"Etc/UTC"}`, the serverless default, and the other two marts were skipped. So the name
  is compared on purpose: `Etc/UTC` has the same clock but means that the setting did not
  arrive.
- **A view that no table reads is not evaluated.** The first version of the guard, read by
  nothing, had no expectation results at all. `fct_spend` therefore cross joins its one row and
  selects none of its columns; the other marts read `fct_spend`, so they come after the guard.
  This works across languages: with `fct_spend` in SQL and the guard in Python, the event log of
  the update has the guard result (`dev`, 2026-12-02).
- **Limit: the guard runs when `fct_spend` is refreshed, not in every update.** In an update
  that planned `fct_spend` as `NO_OP`, there was no guard result. `fct_spend` is the only mart
  that takes the day of a timestamp, and a `NO_OP` calculates nothing.

**Refresh type.** The event log (`event_type = 'planning_information'`) shows how each
materialized view was refreshed. On `dev` (2026-11-28) no incremental refresh happened. The
updates that created the views or ran changed code recomputed them completely. In an update
without new data and with unchanged code, `fct_spend` and `spend_by_category_month` were
`NO_OP` and `supplier_payment_performance` was recomputed completely. Reasons that the engine
gave against an incremental refresh include `EXPECTATIONS_NOT_SUPPORTED` (`fct_spend`, and
`supplier_payment_performance`, which reads the view with the payment checks),
`FINGERPRINT_UNAVAILABLE` (`supplier_payment_performance`) and
`INCREMENTAL_PLAN_REJECTED_BY_COST_MODEL` (`spend_by_category_month`). An update that loads a
new delta into existing views was not observed. The results do not depend on the refresh type,
and at this size a complete recompute is cheap.

## 6. Operational tables (`ops`)

The job tasks write these ([reconcile.py](../src/procurement/ops/reconcile.py); the decisions are
plain Python in [reconcile_rules.py](../src/procurement/ops/reconcile_rules.py)):

| Table | Grain | Columns |
|---|---|---|
| `run_log` | job run × task | `job_run_id, task, started_at, finished_at, status, error_message` |
| `ingestion_log` | file | `job_run_id, source, file, rows_bronze, rows_silver_clean, rows_quarantined, rows_deduped, status (LOADED / PARTIAL / REJECTED / MISMATCH), reject_reason` |
| `expectation_metrics` | job run × update × flow × dataset × expectation | `job_run_id, update_id, flow, dataset, expectation, passed_records, failed_records` |

`job_run_id`, the `rows_*` counts and the `*_records` counts are `BIGINT`, `started_at` and
`finished_at` are `TIMESTAMP`, all other columns are `STRING`. The `setup` job creates the tables.
All rows are written with `MERGE`, so a retried or repaired task updates its rows.

- **`run_log`:** `reconcile` and `notify_on_failure` each write their own row. `reconcile` also
  writes the row of `ingest_pipeline`, with its result state and no times. A repair of a run
  replaces the rows of that run, so an earlier error message is lost.
- **`file`** is the path below the landing Volume, `<source>/<name>`.

**Reconciliation rule:** for every checked file,
`rows_bronze = rows_silver_clean + rows_quarantined`.
`rows_silver_clean` counts the rows of `silver_<source>_clean`, **before** deduplication.
`rows_deduped` is reported separately and is not part of the equation: it is `rows_silver_clean` minus
the number of distinct keys among those rows.

| `status` | Meaning | Task |
|---|---|---|
| `LOADED` | the counts add up, nothing quarantined | passes |
| `PARTIAL` | the counts add up, some rows quarantined | passes |
| `REJECTED` | a file-level defect (`reject_reason`) | **fails** |
| `MISMATCH` | the counts do not add up; the row holds them | **fails** |

The task writes `ingestion_log`, then the metrics, then `run_log`, and then fails, so the evidence
is stored. It also fails if `ingest_pipeline` did not succeed. A failure runs
`notify_on_failure`.

**Which files a run checks:** the files in the Volume or in the tables that have no final status.
- `LOADED`, `PARTIAL` and `REJECTED` rows **of another job run** are final: a rejected file fails
  one run, not every later one.
- `MISMATCH` is never final: every later run checks the file again, and the task fails while the
  mismatch remains. When it resolves, the row takes the new counts and job run.
- Rows **of the current job run** are checked again, so a retry or repair cannot pass just because
  the first attempt had logged the file.
- A file without any rows is `EMPTY_FILE` only if the update succeeded and the file is not newer
  than the job start. A newer one waits for the next run: the pipeline may not have seen it. After
  a failed update such a file gets no row.
- **Unresolved:** a logged file that has no rows now (a `MISMATCH`, for example during a full
  refresh) keeps its row, and the task fails. If its rows never come back, someone has to clear
  the row ([runbook](runbook.md#unresolved-mismatch)).
- Files outside the source folders, and names that start with `_` or `.`, are skipped. That Auto
  Loader skips the same names was not checked.
- The first run of the job logs all earlier files under its own run id.

**File-level problems** are detected here too. A file is marked `REJECTED` only for a file-level
defect: **empty file** (no rows, so the check must start from the files in the Volume),
**missing required column**, or **schema drift** (`data_model.md` §5.1). Bad rows are always
quarantined one by one; their number or share never rejects a file.

**Schema drift** means that more than 5 % of the bronze rows of a file have `_rescued_data`:
`rows with rescued data / rows_bronze > 0.05`. It measures how far a file is from its schema, not
how many bad rows it has. It is covered by local tests with hand-filled `_rescued_data` and is
**unverified on `dev`**: which CSV, JSON or XML changes fill that column is not known (a missing
CSV column does not, section 5).

`reconcile` does not modify business tables, so `REJECTED` records and reports a bad file but does not
remove rows that already passed the row rules.

**Missing columns** are not detected on their own. Bronze reads an absent column as `NULL`, so every
row of such a file is quarantined (`NULL_KEY` for a key column, `NULL_REQUIRED` for another
required one). `reconcile` marks a file `REJECTED` (`MISSING_COLUMN`) when, for one column `<col>`,
**100 %** of its rows have `NULL_KEY:<col>` or `NULL_REQUIRED:<col>` as an entry of
`reason_detail`. It reads `reason_detail`, not `reason_code`, so another defect in a row cannot hide
the missing column. This is a file-level defect, not a row-share threshold: below 100 % nothing is
rejected. Limits:
- a missing **optional** column is not detected: its values are simply `NULL`;
- a file whose rows all leave the same required column empty is rejected too, for example a one-row
  file with one blank value. The two cases look the same in bronze.

### Expectation metrics

`reconcile` reads `event_log('<pipeline_id>')`, which only the
[owner or run-as user](https://docs.databricks.com/aws/en/sql/language-manual/functions/event_log)
may read ([event_log.py](../src/procurement/ops/event_log.py)).

- The job has no reference to the update that its pipeline task started, so it takes **every
  update created since the job started**. That includes retries, and would include a manual
  update in that time, so each row stores `update_id`.
- A dataset that an update did not refresh has no metrics. No row is written for it, and a run
  without any metrics is not an error. The counts never decide whether a run passes.
- Databricks delivers event log entries on a best-effort basis.
- A query that fails does fail the task, after `ingestion_log` has been written.

### Checked on `dev` (2026-11-28)

`landing` is a **managed** Volume; the file arrival trigger works on it without file events. In
about 5 minutes after the trigger was first deployed, the files already there started no run.

| Input | Started by | Files in this run | Result |
|---|---|---|---|
| delta 4, job with the pipeline task only | trigger | not reconciled yet | succeeded |
| no new files (first full job) | by hand | 37 earlier files: 17 `LOADED`, 20 `PARTIAL` | succeeded |
| delta 5 | trigger | 2 `LOADED`, 5 `PARTIAL` | succeeded |
| delta 6 + `missing_column` | trigger | 2 `LOADED`, 5 `PARTIAL`, 1 `REJECTED` `MISSING_COLUMN` (5 rows, all quarantined) | **failed** |
| delta 7 + `empty` | trigger | 3 `LOADED`, 5 `PARTIAL`, 1 `REJECTED` `EMPTY_FILE` | **failed** |
| delta 8 | trigger | 2 `LOADED`, 5 `PARTIAL` | succeeded |

- Each delta started exactly one run: delta 4 about 66 s after its last file, deltas 5–8 between
  79 and 107 s after the `generate_data` command had returned.
- In the failed runs `reconcile` failed, `notify_on_failure` ran and failed, and the run was
  `FAILED`. In the successful runs `notify_on_failure` was `EXCLUDED` and the run `SUCCESS`.
  Every task that ran did so once, with one pipeline update per run.
- **Both failed runs sent their email** on Free Edition: the recipient received one for each, at
  about 12:19 and 12:27 UTC, the times at which the runs of deltas 6 and 7 ended.
- The rejected files of deltas 6 and 7 did not fail the run of delta 8.
- These runs had the trigger unpaused. It has been paused by default on `dev` since then.
- `event_log()` works from the serverless job task. The run without new files stored 3 metric
  rows, the runs of deltas 5–8 between 112 and 124.
- Delta 5 and delta 7 each sent a stale `supplier` record that an earlier delta had sent, as an
  exact copy. It added no second version
  ([query 3](../tests/integration/stage5_scd2_checks.sql)).
- All checks of stages 4–8 and the package check were OK on day 0 to delta 8
  ([stage 8](../tests/integration/stage8_job_ops_checks.sql)).
- Runs with the pipeline task only took 203 s (one run), runs of the full job 248–312 s.

**Not verified:** files that arrive while a run is active (including their deferral by
`reconcile`); `SCHEMA_DRIFT`; a failed pipeline update and a `MISMATCH`, which are covered by
local tests only.

### Package record and check

The pipeline itself writes one more table: `ops.pipeline_package`, a materialized view with one
row ([columns](data_model.md#7-package-record)). It says which `procurement` package the update
that last refreshed it had imported.

1. **Build:** a Hatch build hook ([hatch_build.py](../hatch_build.py)) adds
   `procurement/_build_info.py` to the wheel, not to the source tree: a SHA-256 over the relative
   path and the bytes of every package file, the git sha, a dirty flag and the build time. Editable
   installs get none and read as `unbuilt`.
2. **Record:** [package.py](../src/procurement/pipeline/package.py) takes the values from the
   **imported** `_build_info` module. The pipeline source files and `conf/` come from the synced
   workspace files, so a value read from there or from the pipeline configuration could look
   current while old package code runs. Package metadata (`importlib.metadata`) is read from the
   installed files, which can be newer than a module already in memory.
3. **Expected value:**
   [deployed_package.py](../src/procurement/ops/deployed_package.py) reads the hash from the wheel
   in the deployed pipeline settings. It parses the file and does not run it.
4. **Check:**
   [stage7a_package_checks.sql](../tests/integration/stage7a_package_checks.sql) is OK only for
   exactly one row whose hash is a SHA-256 and equals the expected one.

**Why a content hash:** the git sha is the same for two deploys of one commit with different
uncommitted changes, and the pipeline's wheel has the same version and file name on every deploy.
The hash differs when the package files differ, and the same files give the same hash. It is read
from inside the wheel, not from a version label: in the patched wheel, which the jobs use,
`dynamic_version` replaces any local version label with a timestamp.

Checked on `dev` (2026-11-28) with two builds of one commit, both with uncommitted changes:

| Step | Deployed hash | Recorded hash | Check |
|---|---|---|---|
| deploy 1 and update | H1 | H1 | OK |
| deploy 2, no update | H2 | H1 | NOT OK |
| update | H2 | H2 | OK |

**What the check does not show:**
- The record is a flow of its own. It does not prove that every other table of the same update was
  refreshed, so check the state of the update too.
- The hash covers the package files only: not `conf/`, and not the copies of the pipeline source
  files that Lakeflow runs from the workspace files. `fct_spend.sql` is a package file like
  `gold.py`: it is in the wheel and in the hash, but Lakeflow runs its workspace copy, which is
  always that of the last deploy.
- Deploying identical package code again keeps the hash, so the check can be OK before any update
  has run that deploy.

### Smoke checks

The job `smoke` ([jobs.yml](../resources/jobs.yml)) says whether a deployed target is healthy
([smoke_checks.py](../src/procurement/ops/smoke_checks.py)). It runs after a `procurement_ingest`
run, takes the expected content hash as a job parameter, only reads tables, and has no trigger.
All checks run, and the task fails if any of them does. [CD](#continuous-deployment) runs it. A
`procurement_ingest` run without new files checks no file, so its success says little about the
tables.

| Check | OK when |
|---|---|
| `package` | `ops.pipeline_package` has exactly one row, and its hash is a SHA-256 that equals the expected one (the rule of the [package check](#package-record-and-check)) |
| `bronze` | every source of `sources.yml` has rows in its bronze table |
| `fct_spend` | it has rows, one `invoice_id` each, and as many as silver `supplier_invoice` |
| `ingestion_log` | it has rows, none is `MISMATCH`, and each satisfies the reconciliation rule |

- **Any data:** the checks compare tables with each other and hold no counts of a certain delta.
  `REJECTED` rows are allowed, so a bad file of a demo does not fail every later smoke run.
- **Not a data test:** values, SCD-2 history and the point-in-time join are covered by the stage
  checks in [tests/integration/](../tests/integration/).
- **Hash limit:** after a deploy with unchanged package files the hash check can pass on the row of
  an earlier update. The row's `recorded_at` is printed and not checked.

Checked on `dev` (2026-11-28, day 0 to delta 8): a deploy, a `procurement_ingest` run without new
files (succeeded, 287 s, 0 files checked), then `smoke` (succeeded, 45 s): the hash matched, 10
bronze tables held 6366 rows, `fct_spend` had 432 rows for 432 silver invoices, and the 68 rows
of `ingestion_log` had no mismatch. The trigger stayed paused.

A second `smoke` run got a wrong hash: only `package` was reported as failed, the job run was
`FAILED`, and `bundle run` exited with 1. The other three checks have failed on local Spark only.

**`recorded_at`:** that update replaced the row of 12:31:14 UTC with one of 13:36:37, but it also
ran changed package code. The event log shows a complete recompute of `pipeline_package` in every
update of that day since 11:23, among them four (12:06 to 12:29) that ran the same build as the
update before them, as the build time in the row implies. All four loaded new files.

On `prod`, the update of the [first CD run](#first-cd-run) had the same package files as the update
before it and no new files, and it rewrote the row (13:59:55 to 14:22:33 UTC). It was the first
update after a new deploy, whose build time and git sha are part of the query of the row. An
update without a deploy in between and without new files has not been observed.

### Continuous deployment

[cd.yml](../.github/workflows/cd.yml) deploys `prod` after a push to `main`, unless the push
changes only Markdown files and `docs/`. It can also be started by hand on `main`.

1. The [CI](../.github/workflows/ci.yml) checks run again on the merged code.
2. `bundle deploy -t prod`, without `--auto-approve`: a deploy that would delete or recreate a
   resource is meant to fail.
3. `setup`, which creates only what is missing. It does not migrate a table whose columns changed.
4. One `procurement_ingest` run. CD writes no files, so it loads only what is new.
5. The expected hash of the deployed wheel, then [`smoke`](#smoke-checks) with it.

- **Data:** CD generates none. Before its first run, `prod` has to be set up and day 0 loaded
  once by hand: bronze needs every source folder.
- **Trigger:** a deploy after a push pauses it. A run by hand takes `trigger_pause_status`;
  with `UNPAUSED` it still runs all the steps, and the next deploy pauses the trigger again.
- **No rollback:** if a later step fails, the new version stays deployed. Revert the commit and
  merge again.
- **One deploy at a time:** the concurrency group covers this workflow only, not a deploy or a
  run from a developer machine.
- **Shared workspace:** `dev` and `prod` share the quota, and Free Edition allows one active
  pipeline per type, so do not run a `dev` update during CD.
- **Credentials:** the repository secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (PLAN.md, D3).
  The token's user owns what CD deploys, and receives the failure emails of its job runs.
- **Not verified:** a CD run started by hand, and a failed CD run. That `bundle run` exits with an
  error for a failed job run, which the steps rely on, was tried once, from a developer machine
  ([smoke checks](#smoke-checks)).

### First CD run

On 2026-11-28, the merge of pull request #11 to `main` (commit `bf91424`) started CD. Checks,
deploy, setup, ingest, hash and smoke succeeded; the deploy job took 6 min 35 s.

| `smoke` check | Result |
|---|---|
| `package` | OK: the hash of the [first deploy](#first-prod-deploy), `recorded_at` 14:22:33 UTC, written during this run |
| `bronze` | OK: 10 tables, 5705 rows |
| `fct_spend` | OK: 400 rows, 400 distinct invoice ids, 400 silver invoices |
| `ingestion_log` | OK: 10 files, no mismatch |

The row and file counts equal those after the first `prod` deploy, so no new data was loaded. The
`smoke` job had the ID that the deploy from the developer machine had created: CD updated the same
resources.

### First `prod` deploy

Done once by hand, before CD's first run. The steps marked once load the data; CD repeats the
others on every run.

| Order | Command (`-t prod`) | How often | Result on 2026-11-28 |
|---|---|---|---|
| 1 | `bundle deploy` | every CD run | 4 jobs and the pipeline created, in 20 s |
| 2 | `bundle run setup` | every CD run | 4 schemas, 2 managed Volumes, 3 `ops` tables; the catalog existed |
| 3 | `bundle run generate_data` (day 0, `small`, seed 42) | **once** | 10 files with 5705 records, and the day-0 manifest |
| 4 | `bundle run procurement_ingest` | every CD run; the first one is the **backfill** | succeeded, 295 s: 10 files `LOADED`, 5705 bronze rows, none quarantined |
| 5 | `deployed_package`, then `bundle run smoke` | every CD run | all checks OK, 42 s: 10 bronze tables, 400 rows in `fct_spend` for 400 silver invoices, 10 logged files |

- **Backfill** needs no mechanism of its own: day 0 holds the history, and the first update loads
  it.
- **Day 0 is generated once.** A second run writes the same file names. Auto Loader is not
  expected to read them again (not tried), and with a changed generator the manifest would then
  describe other data than the tables hold.
- **Two pipelines:** `prod`'s pipeline was created next to `dev`'s, in a workspace that already
  had two other pipelines. All were idle. Updates of two pipelines at the same time were not
  tried.
- **Build:** commit `1fe327b`, no uncommitted changes. The package hash was the same as that of
  `dev`'s deploy of an earlier commit with the same package files.
- **After it:** the one update was `COMPLETED`, `run_log` had `SUCCESS` for `ingest_pipeline` and
  `reconcile`, and `expectation_metrics` had 139 rows without a failed record. The trigger of
  `prod` was paused, so the new files started no run: the only `prod` ingest run was the one
  started by hand. `prod` holds day 0 only.

## 7. Re-runs and idempotency

- The pipeline is **triggered** (not continuous): each job run processes only new files, then stops.
- Re-running does not re-read files — Auto Loader state is kept by the pipeline.
- AUTO CDC with `SEQUENCE BY` makes re-applied or out-of-order records safe.
- Full rebuild = pipeline **full refresh** ([runbook](runbook.md#full-refresh)). It has not been
  run yet. Because reconciled files keep a final status, the rebuilt tables are checked only if
  their log rows are reopened first.
- Job `max_concurrent_runs: 1` with queueing on — a run that cannot start yet waits instead of
  overlapping or being skipped. What a file arrival during a run does is not documented and was
  not tested.

## 8. Free Edition constraints

| Constraint | How the design respects it |
|---|---|
| Serverless only | serverless pipeline + serverless job tasks; no cluster config |
| ≤ 5 concurrent job tasks | job has 3 tasks; parallelism lives inside the pipeline |
| One active pipeline per type | one pipeline per target holds all layers; those of `dev` and `prod` exist side by side, and are not meant to run at the same time |
| Limited outbound internet | generator uses the stdlib + pyarrow only; no downloads at runtime; no task sends mail, the job's own failure notification does (delivered on `dev`, 2026-11-28) |
| Fair-usage quota | demo-sized volumes (data_model.md), `small` scale for tests |
| Single workspace | dev/prod via bundle targets + schema prefix |
| Tags | plain tags and resource tags only. Governed tags and ABAC masking exist on Free Edition (checked 2026-12-02) but are not used ([Tags](#tags)) |
| Removed datasets stay | a materialized view whose definition is removed from the pipeline is not dropped by the next update: it stays queryable (`dev`, 2026-12-02). Drop it by hand |

## 9. Optional bonus — SCD-2 "by hand"

To show the mechanics hidden by AUTO CDC: a pure-PySpark module `scd2_manual.py` (hash of tracked
columns → close current row → insert new version via `MERGE`), unit-tested locally and applied to one
dimension in a separate schema. The README then compares both implementations side by side.
