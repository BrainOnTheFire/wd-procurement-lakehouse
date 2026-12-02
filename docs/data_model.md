# Data model

Synthetic **procurement** domain: 10 source files → 11 silver tables → 3 gold marts.
All values are generated; IDs use readable prefixes (`SUP-00042`, `PO-0001234`).

## 1. Overview

| # | Silver table | Source format | Load type | Rows (`full` scale, day 0) | Delta per day |
|---|---|---|---|---:|---:|
| 1 | `currency` | CSV | SCD-1 upsert | 12 | — |
| 2 | `payment_terms` | CSV | SCD-1 upsert | 6 | — |
| 3 | `exchange_rate` | CSV | merge | 12 × 365 | 12 |
| 4 | `location` | JSON (array) | **SCD-2** | 50 | 0–3 changes |
| 5 | `spend_category` | CSV | **SCD-2** | 40 | 0–2 changes |
| 6 | `supplier` | CSV | **SCD-2** | 3 000 | ~30 new, ~60 changed |
| 7 | `cost_center` | JSON (nested) | **SCD-2** | 300 | ~5 changed |
| 8 | `purchase_order` | JSON Lines (lines nested) | merge | 50 000 | ~500 new, ~1 500 status updates |
| 9 | `purchase_order_line` | ← exploded from #8 | merge | ~150 000 | ~1 500 |
| 10 | `supplier_invoice` | XML | merge | 40 000 | ~400 new, ~800 updates |
| 11 | `invoice_payment` | Parquet | merge | 35 000 | ~400 |

`small` scale (tests/CI) is about 1 % of `full`, with floors for the small tables:

| Source | `small`, day 0 | `small`, per delta |
|---|---:|---:|
| `currency` / `payment_terms` | 12 / 6 | — |
| `exchange_rate` | 12 × 365 (every day, so USD joins work) | 12 |
| `location` | 5 | 0–1 changes |
| `spend_category` | 12 | 0–1 changes |
| `supplier` | 30 | 1 new, 2 changed |
| `cost_center` | 10 | 1 changed |
| `purchase_order` (lines follow) | 500 | 5 new, 15 updates |
| `supplier_invoice` | 400 | 4 new, 8 updates |
| `invoice_payment` | 350 | 4 |

In addition, each delta holds one out-of-order record for `supplier`, `purchase_order` and
`supplier_invoice` (section 5.2). A source without changes on a day gets no file. Each delta also
contains **deliberately bad rows** (section 5).

**Dates:** day 0 is the snapshot of 2025-12-31, with facts dated in 2025 and day-0 dimension versions
dated in 2024. Delta *N* (1–365) happens *N* days later. The same seed and arguments give the same files.

Common columns:
- **bronze**: all source columns as declared (`STRING` for CSV, JSON and XML; Parquet keeps its types) + `_source_file`, `_file_modification_time`, `_ingested_at`, `_rescued_data`. The column types in sections 2–4 are the **silver** types.
- **silver SCD-2** (AUTO CDC): `__START_AT`, `__END_AT` (null = current) added by the engine; `updated_at` is the sequence column.
- **silver SCD-1**: `_source_file`, `_ingested_at` kept for provenance.
- **quarantine_&lt;source&gt;**: source columns under silver names, values as read in bronze + `reason_code`, `reason_detail`, `_source_file`, `_file_modification_time`, `_ingested_at`, `_rescued_data`.
- **silver_&lt;source&gt;_clean**: typed silver columns + the bronze metadata columns, `_rescued_data` and the helper columns `_raw`, `fk_ok_<column>` (architecture.md §5).
- A column is **required** unless its notes say nullable.
- The silver tables of sections 2.1–2.3 keep `_source_file` and `_ingested_at` too.

Legend: **PK** = business key, **H** = tracked column (`TRACK HISTORY ON`, a change creates a new SCD-2 version), **FK** → referenced table.

---

## 2. Reference data

`currency` and `payment_terms` are SCD-1 upserts, like `exchange_rate`: the latest file wins per
key (`SEQUENCE BY _file_modification_time`). A code that a later file no longer has stays in the
table.

### 2.1 `currency` — CSV, SCD-1 upsert
| Column | Type | Notes |
|---|---|---|
| `currency_code` | STRING | **PK**, 3 letters |
| `currency_name` | STRING | |
| `minor_units` | INT | 0–3 |
| `is_active` | BOOLEAN | |

```csv
currency_code,currency_name,minor_units,is_active
USD,US Dollar,2,true
EUR,Euro,2,true
```

### 2.2 `payment_terms` — CSV, SCD-1 upsert
| Column | Type | Notes |
|---|---|---|
| `payment_terms_code` | STRING | **PK**: `DUE_ON_RECEIPT, NET15, NET30, NET45, NET60, EOM` |
| `description` | STRING | |
| `due_days` | INT | ≥ 0 |
| `discount_pct` | DECIMAL(5,2) | nullable |
| `discount_days` | INT | nullable; required if `discount_pct` set |

### 2.3 `exchange_rate` — CSV, merge on key
| Column | Type | Notes |
|---|---|---|
| `rate_date` | DATE | **PK** (with currency) |
| `currency_code` | STRING | **PK**, FK → currency |
| `rate_to_usd` | DECIMAL(18,8) | > 0; USD = 1 |

### 2.4 `location` — JSON array, SCD-2
| Column | Type | Notes |
|---|---|---|
| `location_id` | STRING | **PK**, `LOC-0001` |
| `location_name` | STRING | **H** |
| `country_code` | STRING | **H**, 2 letters |
| `city` | STRING | **H** |
| `region` | STRING | **H**, `NA / EMEA / APAC / LATAM` |
| `address.line1` → `address_line1` | STRING | **H** (flattened from nested object) |
| `address.postal_code` → `postal_code` | STRING | **H** |
| `is_active` | BOOLEAN | **H** (closing an office = new version) |
| `updated_at` | TIMESTAMP | → `__START_AT` |

```json
[{"location_id":"LOC-0007","location_name":"Lisbon Hub","country_code":"PT","city":"Lisbon",
  "region":"EMEA","address":{"line1":"Rua Exemplo 10","postal_code":"1000-001"},
  "is_active":true,"updated_at":"2026-01-15T08:00:00Z"}]
```

### 2.5 `spend_category` — CSV, SCD-2, hierarchy
| Column | Type | Notes |
|---|---|---|
| `category_id` | STRING | **PK**, `CAT-010` |
| `category_name` | STRING | **H** (renames happen in deltas) |
| `parent_category_id` | STRING | **H**, nullable, FK → spend_category (self) |
| `level` | INT | 1–3 |
| `is_active` | BOOLEAN | **H** |
| `updated_at` | TIMESTAMP | → `__START_AT` |

---

## 3. Dimensions

### 3.1 `supplier` — CSV, SCD-2
| Column | Type | Notes |
|---|---|---|
| `supplier_id` | STRING | **PK**, `SUP-00001` |
| `supplier_name` | STRING | **H** |
| `tax_id` | STRING | synthetic, format `XX-0000000` |
| `country_code` | STRING | **H** |
| `city` | STRING | **H** |
| `address_line1` | STRING | **H** |
| `spend_category_id` | STRING | **H**, FK → spend_category |
| `payment_terms_code` | STRING | **H**, FK → payment_terms |
| `default_currency_code` | STRING | **H**, FK → currency |
| `status` | STRING | **H**, `ACTIVE / ON_HOLD / INACTIVE` |
| `contact_email` | STRING | synthetic, not in `track_history_columns` (no new version) |
| `updated_at` | TIMESTAMP | → `__START_AT` |

```csv
supplier_id,supplier_name,tax_id,country_code,city,address_line1,spend_category_id,payment_terms_code,default_currency_code,status,contact_email,updated_at
SUP-00042,Borcen Components,AB-1234567,DE,Hamburg,Musterstrasse 5,CAT-021,NET30,EUR,ACTIVE,ap@borcen.example,2026-03-02T10:15:00Z
```

### 3.2 `cost_center` — JSON (nested), SCD-2, hierarchy
| Column | Type | Notes |
|---|---|---|
| `cost_center_id` | STRING | **PK**, `CC-100` |
| `cost_center_name` | STRING | **H** |
| `parent_cost_center_id` | STRING | **H**, nullable, FK → cost_center (self) |
| `owner.name` → `owner_name` | STRING | **H** |
| `owner.email` → `owner_email` | STRING | not in `track_history_columns` (no new version) |
| `location_id` | STRING | **H**, FK → location |
| `is_active` | BOOLEAN | **H** |
| `updated_at` | TIMESTAMP | → `__START_AT` |

---

## 4. Facts

### 4.1 `purchase_order` + `purchase_order_line` — JSON Lines, lines nested
One JSON object per line; `lines` array is exploded into `purchase_order_line` in silver.

`purchase_order`
| Column | Type | Notes |
|---|---|---|
| `po_id` | STRING | **PK**, `PO-0000001` |
| `supplier_id` | STRING | FK → supplier |
| `cost_center_id` | STRING | FK → cost_center |
| `order_date` | DATE | not in future as seen from the record: `order_date <= to_date(updated_at)`, so a full refresh gives the same result |
| `currency_code` | STRING | FK → currency |
| `status` | STRING | `DRAFT / APPROVED / SENT / RECEIVED / CLOSED / CANCELLED` |
| `buyer_name` | STRING | synthetic |
| `total_amount` | DECIMAL(18,2) | **derived in silver** = Σ `line_amount` |
| `updated_at` | TIMESTAMP | MERGE applies only if newer |

`purchase_order_line`
| Column | Type | Notes |
|---|---|---|
| `po_id` | STRING | **PK** (1/2), FK → purchase_order |
| `line_no` | INT | **PK** (2/2) |
| `spend_category_id` | STRING | FK → spend_category |
| `item_description` | STRING | |
| `quantity` | DECIMAL(12,2) | > 0 |
| `unit_price` | DECIMAL(18,2) | > 0 |
| `line_amount` | DECIMAL(18,2) | = quantity × unit_price (± 0.01) |
| `updated_at` | TIMESTAMP | taken from the PO; sequences the lines |

`purchase_order_line` also keeps `_source_file` and `_ingested_at`, like every SCD-1 table. A PO is
checked together with its lines: `quarantine_purchase_order` holds one row per rejected PO, with the
`lines` array as received, and there is no quarantine table for lines. If an update of a PO is
rejected, silver keeps the last valid version. Limitation: lines are upserted, never deleted, so a
line that a newer PO version no longer has would stay (the generator never removes lines;
[architecture.md §5](architecture.md#5-layers-inside-the-pipeline)).

```json
{"po_id":"PO-0001234","supplier_id":"SUP-00042","cost_center_id":"CC-140","order_date":"2026-03-05",
 "currency_code":"EUR","status":"APPROVED","buyer_name":"K. Lumvex","updated_at":"2026-03-05T12:00:00Z",
 "lines":[{"line_no":1,"spend_category_id":"CAT-021","item_description":"Bearings 6204",
           "quantity":200,"unit_price":1.85,"line_amount":370.00}]}
```

### 4.2 `supplier_invoice` — XML (`rowTag = Invoice`), merge
| Column | Type | Notes |
|---|---|---|
| `invoice_id` | STRING | **PK**, `INV-0000001` |
| `po_id` | STRING | FK → purchase_order (nullable: non-PO invoices ~5 %); an invoice of a rejected PO is rejected too ([D4](../PLAN.md#6-decisions)) |
| `supplier_id` | STRING | FK → supplier |
| `invoice_date` | DATE | |
| `due_date` | DATE | ≥ `invoice_date` |
| `currency_code` | STRING | FK → currency |
| `amount` | DECIMAL(18,2) | > 0 |
| `tax_amount` | DECIMAL(18,2) | ≥ 0 |
| `status` | STRING | `RECEIVED / APPROVED / PAID / DISPUTED / VOID` |
| `updated_at` | TIMESTAMP | MERGE applies only if newer |

```xml
<Invoices>
  <Invoice>
    <InvoiceId>INV-0000777</InvoiceId><PoId>PO-0001234</PoId><SupplierId>SUP-00042</SupplierId>
    <InvoiceDate>2026-03-20</InvoiceDate><DueDate>2026-04-19</DueDate>
    <Currency>EUR</Currency><Amount>370.00</Amount><TaxAmount>70.30</TaxAmount>
    <Status>APPROVED</Status><UpdatedAt>2026-03-21T09:00:00Z</UpdatedAt>
  </Invoice>
</Invoices>
```
XML element names are PascalCase; silver renames them to snake_case via config. A null `po_id` is
written by leaving `PoId` out.

**Status rules in the generated data:** an invoice becomes `PAID` only when its payments cover its
total (`amount + tax_amount`), and then it does so in the same run. Only `APPROVED` invoices receive
payments, and payments never exceed the total. Only unpaid invoices are `DISPUTED` or `VOID`.
A delta's invoice updates are, in this order: invoices paid in full that day (→ `PAID`), status steps
of `RECEIVED` / `DISPUTED` invoices, and later `due_date`s of open invoices to fill the daily volume.

### 4.3 `invoice_payment` — Parquet, merge on key
| Column | Type | Notes |
|---|---|---|
| `payment_id` | STRING | **PK**, `PAY-0000001` |
| `invoice_id` | STRING | FK → supplier_invoice |
| `payment_date` | DATE | ≥ invoice_date (checked in gold, warning only) |
| `amount` | DECIMAL(18,2) | > 0; partial payments allowed |
| `currency_code` | STRING | FK → currency |
| `payment_method` | STRING | `ACH / WIRE / CARD / CHECK` |

---

## 5. Data quality

### 5.1 Check types (reusable functions, configured per source)
| Check | Level | Reason code | Example |
|---|---|---|---|
| file not empty | file | `EMPTY_FILE` | 0 rows |
| required columns present | file | `MISSING_COLUMN` | `supplier_id` absent from CSV header: every row fails the not-null check on that column (architecture.md §6) |
| schema match | file | `SCHEMA_DRIFT` | more than 5 % of the file's bronze rows have `_rescued_data`, so the file does not match its schema. It measures schema mismatch, not bad rows. Covered by local tests only, **unverified on `dev`** |
| not null | row | `NULL_KEY` / `NULL_REQUIRED` | `po_id` is null |
| exact duplicate | row | `DUPLICATE_KEY` | the same row twice in one file. **Not quarantined:** deduplicated by `AUTO CDC` (outcome `DEDUPED`); the code is used in the generator manifest and is not a quarantine reason |
| type / parse | row | `BAD_TYPE` | `order_date = "2026-13-45"`: `try_cast` of a non-empty value gives `NULL` (text formats only) |
| enum | row | `BAD_ENUM` | `status = "APPROVD"` |
| range | row | `OUT_OF_RANGE` | `amount <= 0` |
| cross-column | row | `RULE_VIOLATION` | `due_date < invoice_date`, `line_amount ≠ qty × price` |
| referential (FK) | row | `UNKNOWN_FK` | `supplier_id` not in current suppliers |

Rejected rows → `silver.quarantine_<source>` (record + reason code). Valid rows continue.
`NULL_KEY` applies to key columns, `NULL_REQUIRED` to the other required ones; a blank value counts
as null. A row with several defects is quarantined once: `reason_code` is the first failure and
`reason_detail` lists all of them (order and format: architecture.md §5).
File-level checks are evaluated by the `reconcile` task (see architecture.md §6). Only they reject
a file: bad rows are quarantined individually, however many there are.
Rows that share a key but differ are not covered by these checks; the generator does not produce them
within one sequence value.
A PO whose **any** line fails is rejected **as a whole** (header + lines) — keeps header totals consistent.

### 5.2 Bad rows the generator injects (per delta)
Day 0 is clean. Every delta file of the sources below gets bad rows: about 3 % of the file, but at
least one of each applicable type. Small files therefore have a much higher share (`small` scale, and
`exchange_rate` at any scale: 4 of 16 rows).

| Source | `NULL_KEY` | `DUPLICATE_KEY` | `BAD_TYPE` | `BAD_ENUM` | `OUT_OF_RANGE` | `RULE_VIOLATION` | `UNKNOWN_FK` |
|---|---|---|---|---|---|---|---|
| `exchange_rate` | ✔ | ✔ | `rate_date` | | negative rate | | |
| `supplier` | ✔ | ✔ | `updated_at` | `status` | | | |
| `purchase_order` | ✔ | ✔ | `order_date` | `status` | negative line | line amount mismatch | supplier |
| `supplier_invoice` | ✔ | ✔ | `invoice_date` | `status` | negative amount | due before invoice | supplier |
| `invoice_payment` | ✔ | ✔ | — (typed Parquet) | `payment_method` | negative amount | | |

- Bad rows are **extra** rows with exactly one defect each. Valid rows never reference them, so one
  rejection cannot cause others. A duplicate is an exact copy of a valid row earlier in the same file.
- Optionally (`--bad-file`) one extra bad `supplier` file next to the valid one: `empty` (header only)
  or `missing_column` (no `supplier_id`).

Every injected defect is written to a generator **manifest** (`expected_rejections.json`), so an
integration test can assert *exactly* which rows must land in quarantine:

- `rejections`: one entry per bad row with `file`, `record_number` (1-based), `key`, `reason_code`,
  `detail`, the raw `record` (identifies rows with a null key) and `expected_outcome`.
- `bad_files`: one entry per bad file with `reason_code`, `row_count` and `expected_outcome`.
- `expected_outcome`: `QUARANTINED` (rows must be in quarantine; also used for `missing_column`) |
  `DEDUPED` (the row appears once in silver and not in quarantine) | `FILE_REJECTED` (the empty file:
  rejected, with no row to quarantine).
- `expected_changes`: valid rows planted for later stages, in every delta:

| Source | `change_type` | `expected_effect` |
|---|---|---|
| `supplier` (one that has invoices) | `PAYMENT_TERMS_CHANGE` | `NEW_VERSION` |
| `supplier` | `UNTRACKED_ONLY_CHANGE` (`contact_email`) | `NO_NEW_VERSION` |
| `supplier` | `OUT_OF_ORDER` (older `updated_at`) | `CURRENT_VERSION_UNCHANGED`: SCD-2 should add it to history, not ignore it |
| `purchase_order`, `supplier_invoice` | `OUT_OF_ORDER` | `IGNORED` (SCD-1) |

## 6. Gold marts

| Mart | Grain | Built from |
|---|---|---|
| `fct_spend` | invoice | invoice ⋈ supplier (as of `invoice_date`) ⋈ payment_terms ⋈ PO ⋈ cost_center (as of `order_date`) ⋈ exchange_rate (`invoice_date`) → `amount_usd` |
| `supplier_payment_performance` | supplier × month of `invoice_date` | `fct_spend` ⋈ payments: avg days to pay, % paid on time, open amount |
| `spend_by_category_month` | month × category (all levels) × cost_center | PO lines (committed spend) and `fct_spend` (invoiced spend, category via supplier as-of), rolled up through the `spend_category` hierarchy |

The point-in-time join is the showcase: an invoice from March keeps the supplier's March payment terms
even after the supplier changes terms in April
([the rule](architecture.md#5-layers-inside-the-pipeline)).

USD amounts are `DECIMAL(18,2)`: each source amount × `rate_to_usd` of its business date and
currency, rounded half up, then summed. A month is its first day, a `DATE`.

### 6.1 `fct_spend`
All invoices, whatever their status. Every join is a left join.

| Columns | From |
|---|---|
| `invoice_id`, `po_id`, `supplier_id`, `invoice_date`, `invoice_month`, `due_date`, `status`, `currency_code`, `amount`, `tax_amount` | `supplier_invoice` |
| `supplier_name`, `supplier_country_code`, `spend_category_id`, `payment_terms_code`, `supplier_version_start` | the `supplier` version of `invoice_date` |
| `payment_terms_due_days`, `terms_due_date` (= `invoice_date` + days) | `payment_terms` of that version |
| `order_date` | `purchase_order` |
| `cost_center_id` (of the PO), `cost_center_name`, `cost_center_version_start` | the `cost_center` version of `order_date` |
| `rate_to_usd`, `amount_usd`, `tax_amount_usd` | `exchange_rate` of `invoice_date` |

A non-PO invoice has no `order_date` and no cost center. Without a rate, the USD columns are `NULL`.

Defined in SQL ([fct_spend.sql](../src/procurement/pipeline/fct_spend.sql)) and clustered by
`invoice_date, supplier_id` ([why](architecture.md#gold--materialized-views)).

### 6.2 `supplier_payment_performance`
`VOID` invoices are left out; all others count, `DISPUTED` too. Columns: `supplier_id`,
`invoice_month`, `supplier_name` (the current one) and:

| Column | Definition |
|---|---|
| `invoice_count` | invoices of the supplier dated in the month |
| `paid_invoice_count` | invoices whose payments cover `amount + tax_amount`, whatever the status says |
| `avg_days_to_pay` | over paid invoices: last `payment_date` − `invoice_date`; `NULL` if none is paid |
| `paid_on_time_count` | paid invoices whose last `payment_date` ≤ `terms_due_date` |
| `paid_on_time_pct` | `paid_on_time_count` / `paid_invoice_count` × 100; `NULL` if none is paid |
| `invoiced_amount_usd` | Σ (`amount_usd` + `tax_amount_usd`) |
| `open_amount_usd` | Σ unpaid rest of each invoice (never below 0) × rate of `invoice_date` |

- **On time** is measured by the payment terms the supplier had on the invoice date, not by
  `due_date`: later deltas move `due_date` of open invoices (section 4.2). A paid invoice without
  `terms_due_date` counts as not on time.
- The percentage covers paid invoices only. Counting overdue unpaid ones would need the current
  date, so the result would depend on when it is refreshed.
- `open_amount_usd` reflects every payment loaded so far; it is not a balance at the end of the
  month. Tax and amount are converted together here and separately in `invoiced_amount_usd`, so
  an unpaid invoice can differ by 0.01 between the two.
- A payment in another currency than its invoice cannot be added up: it is not counted, and a
  warning reports it. A payment dated before its invoice counts and is reported too (section 4.3).
- An invoice without a rate is missing from both USD sums (`fct_spend` reports it).

### 6.3 `spend_by_category_month`
Columns: `month`, `category_id`, `category_name`, `parent_category_id`, `category_level`,
`cost_center_id`, `committed_amount_usd`, `invoiced_amount_usd`, `amounts_without_rate`.

| | Committed | Invoiced |
|---|---|---|
| Source | PO lines of orders that are not `DRAFT` or `CANCELLED` | `fct_spend` without `VOID` |
| Amount (net of tax) | `line_amount` | `amount` |
| Date (month and rate) | `order_date` | `invoice_date` |
| Category | of the line | of the supplier on `invoice_date` |
| Cost center | of the PO | of the PO; `NULL` for a non-PO invoice |

- **A parent includes everything below it**, so add up rows of one `category_level` only.
- **Hierarchy:** the current versions of `spend_category` (name, parent, level), unlike the other
  dimensions: a renamed or moved category reports its whole history in one place.
- Spend whose category is unknown stays in a row with a `NULL` category, so level-1 rows plus
  `NULL` rows give the total.
- `amounts_without_rate` counts the lines and invoices of the row that have no rate; their USD
  amount is missing from the sums.

**Limitation: committed and invoiced amounts do not compare within a category.** They take the
category from different places: a PO line has its own, while an invoice has no lines and gets the
category of its supplier. The generator picks the category of a line independently of the
supplier's, so a category can have much of one and little of the other. Totals over all
categories are comparable in scope only: they still differ by date, status filters and non-PO
invoices.

## 7. Package record

`ops.pipeline_package` is not business data: a materialized view with one row that says which
`procurement` package an update ran
([how it is used](architecture.md#package-record-and-check)). The other `ops` tables are described
in [architecture.md §6](architecture.md#6-operational-tables-ops).

| Column | Type | Content |
|---|---|---|
| `content_hash` | `STRING` | SHA-256 (hex) of the package files, from the imported package; `unbuilt` without build information |
| `git_sha` | `STRING` | commit of the build, or `unknown` |
| `git_dirty` | `BOOLEAN` | uncommitted changes anywhere in the repository at build time, including untracked files that are not ignored; `NULL` if unknown |
| `built_at` | `STRING` | build time, ISO 8601 in UTC, or `unknown` |
| `package_version` | `STRING` | `procurement.__version__` of the imported package; informative, a deploy does not change it |
| `recorded_at` | `TIMESTAMP` | when the row was computed |

## 8. Tags

Plain Unity Catalog tags; metadata only, they mask nothing. Why, how they are applied and how
masking could be added later: [architecture.md, Tags](architecture.md#tags).

| Where | Tag |
|---|---|
| each schema | `layer` = `bronze`, `silver`, `gold` or `ops` (the schema name without the prefix), `domain` = `procurement` |
| each streaming table and materialized view | `layer` = the layer of its schema |
| a personal-data column | `pii` = the kind below |

The personal-data columns come from `pii_columns` in [sources.yml](../conf/sources.yml). Each is
tagged in the final silver table, in `silver_<source>_clean` and in `quarantine_<source>`, which
hold the same values.

| Source | Column | `pii` |
|---|---|---|
| `supplier` | `contact_email` | `email` |
| `supplier` | `tax_id` | `tax_id` |
| `cost_center` | `owner_email` | `email` |
| `cost_center` | `owner_name` | `person_name` |
| `purchase_order` | `buyer_name` | `person_name` |

No gold column carries one of these. The bronze tables keep the raw values and are not tagged.
Check: [stage9b_tags_checks.sql](../tests/integration/stage9b_tags_checks.sql).
