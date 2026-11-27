# Data model

Synthetic **procurement** domain: 10 source files → 11 silver tables → 3 gold marts.
All values are generated; IDs use readable prefixes (`SUP-00042`, `PO-0001234`).

## 1. Overview

| # | Silver table | Source format | Load type | Rows (`full` scale, day 0) | Delta per day |
|---|---|---|---|---:|---:|
| 1 | `currency` | CSV | overwrite | 12 | — |
| 2 | `payment_terms` | CSV | overwrite | 6 | — |
| 3 | `exchange_rate` | CSV | append | 12 × 365 | 12 |
| 4 | `location` | JSON (array) | **SCD-2** | 50 | 0–3 changes |
| 5 | `spend_category` | CSV | **SCD-2** | 40 | 0–2 changes |
| 6 | `supplier` | CSV | **SCD-2** | 3 000 | ~30 new, ~60 changed |
| 7 | `cost_center` | JSON (nested) | **SCD-2** | 300 | ~5 changed |
| 8 | `purchase_order` | JSON Lines (lines nested) | merge | 50 000 | ~500 new, ~1 500 status updates |
| 9 | `purchase_order_line` | ← exploded from #8 | merge | ~150 000 | ~1 500 |
| 10 | `supplier_invoice` | XML | merge | 40 000 | ~400 new, ~800 updates |
| 11 | `invoice_payment` | Parquet | append | 35 000 | ~400 |

`small` scale (tests/CI) ≈ 1% of `full`. Each delta contains **2–5 % deliberately bad rows** (section 5).

Common columns:
- **bronze**: all source columns as declared + `_source_file`, `_file_modification_time`, `_ingested_at`, `_rescued_data`.
- **silver SCD-2** (AUTO CDC): `__START_AT`, `__END_AT` (null = current) added by the engine; `updated_at` is the sequence column.
- **silver SCD-1 / append**: `_source_file`, `_ingested_at` kept for provenance.
- **quarantine_&lt;source&gt;**: source columns + `reason_code`, `reason_detail`, `_source_file`, `_ingested_at`.

Legend: **PK** = business key, **H** = tracked column (`TRACK HISTORY ON`, a change creates a new SCD-2 version), **FK** → referenced table.

---

## 2. Reference data

### 2.1 `currency` — CSV, overwrite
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

### 2.2 `payment_terms` — CSV, overwrite
| Column | Type | Notes |
|---|---|---|
| `payment_terms_code` | STRING | **PK**: `DUE_ON_RECEIPT, NET15, NET30, NET45, NET60, EOM` |
| `description` | STRING | |
| `due_days` | INT | ≥ 0 |
| `discount_pct` | DECIMAL(5,2) | nullable |
| `discount_days` | INT | nullable; required if `discount_pct` set |

### 2.3 `exchange_rate` — CSV, append + dedupe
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
| `updated_at` | TIMESTAMP | → `valid_from` |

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
| `updated_at` | TIMESTAMP | → `valid_from` |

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
| `contact_email` | STRING | synthetic, not tracked in hash (noise) |
| `updated_at` | TIMESTAMP | → `valid_from` |

```csv
supplier_id,supplier_name,tax_id,country_code,city,address_line1,spend_category_id,payment_terms_code,default_currency_code,status,contact_email,updated_at
SUP-00042,Northwind Components,AB-1234567,DE,Hamburg,Musterstrasse 5,CAT-021,NET30,EUR,ACTIVE,ap@northwind.example,2026-03-02T10:15:00Z
```

### 3.2 `cost_center` — JSON (nested), SCD-2, hierarchy
| Column | Type | Notes |
|---|---|---|
| `cost_center_id` | STRING | **PK**, `CC-100` |
| `cost_center_name` | STRING | **H** |
| `parent_cost_center_id` | STRING | **H**, nullable, FK → cost_center (self) |
| `owner.name` → `owner_name` | STRING | **H** |
| `owner.email` → `owner_email` | STRING | not in hash |
| `location_id` | STRING | **H**, FK → location |
| `is_active` | BOOLEAN | **H** |
| `updated_at` | TIMESTAMP | → `valid_from` |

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
| `order_date` | DATE | not in future |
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

```json
{"po_id":"PO-0001234","supplier_id":"SUP-00042","cost_center_id":"CC-140","order_date":"2026-03-05",
 "currency_code":"EUR","status":"APPROVED","buyer_name":"J. Doe","updated_at":"2026-03-05T12:00:00Z",
 "lines":[{"line_no":1,"spend_category_id":"CAT-021","item_description":"Bearings 6204",
           "quantity":200,"unit_price":1.85,"line_amount":370.00}]}
```

### 4.2 `supplier_invoice` — XML (`rowTag = Invoice`), merge
| Column | Type | Notes |
|---|---|---|
| `invoice_id` | STRING | **PK**, `INV-0000001` |
| `po_id` | STRING | FK → purchase_order (nullable: non-PO invoices ~5 %) |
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
XML element names are PascalCase; silver renames them to snake_case via config.

### 4.3 `invoice_payment` — Parquet, append + dedupe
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
| required columns present | file | `MISSING_COLUMN` | `supplier_id` absent from CSV header |
| rescued data share ≤ 5 % | file | `SCHEMA_DRIFT` | many values not matching schema |
| not null | row | `NULL_KEY` / `NULL_REQUIRED` | `po_id` is null |
| unique in batch | row | `DUPLICATE_KEY` | same `invoice_id` twice in one file |
| type / parse | row | `BAD_TYPE` | `order_date = "2026-13-45"` |
| enum | row | `BAD_ENUM` | `status = "APPROVD"` |
| range | row | `OUT_OF_RANGE` | `amount <= 0` |
| cross-column | row | `RULE_VIOLATION` | `due_date < invoice_date`, `line_amount ≠ qty × price` |
| referential (FK) | row | `UNKNOWN_FK` | `supplier_id` not in current suppliers |

Rejected rows → `silver.quarantine_<source>` (record + reason code). Valid rows continue.
File-level checks are evaluated by the `reconcile` task (see architecture.md §6).
A PO whose **any** line fails is rejected **as a whole** (header + lines) — keeps header totals consistent.

### 5.2 Bad rows the generator injects (per delta)
`NULL_KEY`, `DUPLICATE_KEY`, `BAD_TYPE` (date), `BAD_ENUM`, `OUT_OF_RANGE` (negative amount),
`RULE_VIOLATION` (due before invoice; line amount mismatch), `UNKNOWN_FK` (non-existent supplier).
Optionally one whole bad file per run: `EMPTY_FILE` or `MISSING_COLUMN`.

Every injected defect is also written to a generator **manifest** (`expected_rejections.json`), so an
integration test can assert *exactly* which rows must land in quarantine.

## 6. Gold marts

| Mart | Grain | Built from |
|---|---|---|
| `fct_spend` | invoice | invoice ⋈ supplier (as of `invoice_date`) ⋈ PO ⋈ cost_center (as of `order_date`) ⋈ exchange_rate (`invoice_date`) → `amount_usd` |
| `supplier_payment_performance` | supplier × month | invoices ⋈ payments ⋈ payment_terms: avg days to pay, % paid on time, open amount |
| `spend_by_category_month` | category (all levels) × cost_center × month | PO lines (committed spend) and `fct_spend` (invoiced spend, category via supplier as-of), rolled up through the `spend_category` hierarchy |

The point-in-time join is the showcase: an invoice from March keeps the supplier's March payment terms
even after the supplier changes terms in April.
