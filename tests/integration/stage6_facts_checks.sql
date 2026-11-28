-- Stage 6 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: scale small, seed 42, after day0 + delta 1 (+ delta 2) have gone through the pipeline.
-- Expected values come from the manifests and from the clean tables, except in queries 6 and 7.
-- Every manifest in the Volume must belong to a run that the pipeline has loaded; query 1
-- shows whether that is so.
-- So far: supplier_invoice and invoice_payment.

-- 1. Per file: the manifest's records = bronze = clean + quarantine, and the quarantined rows
--    are as many as the manifest's QUARANTINED entries.
--    Expected: 4 rows after delta 1, 6 after delta 2, all OK. A delta file has 6 quarantined
--    invoices or 3 quarantined payments.
WITH manifests AS (
  SELECT files, rejections
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'files ARRAY<STRUCT<source: STRING, file: STRING, records: INT>>,
      rejections ARRAY<STRUCT<file: STRING, expected_outcome: STRING>>'
  )
),
expected AS (
  SELECT entry.source AS source, entry.file AS file, entry.records AS records,
    size(filter(rejections,
      r -> r.file = entry.file AND r.expected_outcome = 'QUARANTINED')) AS expected_quarantined
  FROM (SELECT explode(files) AS entry, rejections FROM manifests)
  WHERE entry.source IN ('supplier_invoice', 'invoice_payment')
),
counted AS (
  SELECT 'supplier_invoice' AS source, 'bronze' AS side, _source_file
  FROM procurement.dev_bronze.bronze_supplier_invoice
  UNION ALL
  SELECT 'supplier_invoice', 'clean', _source_file
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  UNION ALL
  SELECT 'supplier_invoice', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_supplier_invoice
  UNION ALL
  SELECT 'invoice_payment', 'bronze', _source_file
  FROM procurement.dev_bronze.bronze_invoice_payment
  UNION ALL
  SELECT 'invoice_payment', 'clean', _source_file
  FROM procurement.dev_silver.silver_invoice_payment_clean
  UNION ALL
  SELECT 'invoice_payment', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_invoice_payment
),
actual AS (
  SELECT source, regexp_extract(_source_file, '[^/]+/[^/]+$', 0) AS file,
    count_if(side = 'bronze') AS bronze_rows,
    count_if(side = 'clean') AS clean_rows,
    count_if(side = 'quarantine') AS quarantined_rows
  FROM counted
  GROUP BY ALL
)
SELECT coalesce(e.source, a.source) AS source, coalesce(e.file, a.file) AS file,
  e.records AS manifest_records, a.bronze_rows, a.clean_rows, e.expected_quarantined,
  a.quarantined_rows,
  CASE
    WHEN a.bronze_rows = e.records AND a.bronze_rows = a.clean_rows + a.quarantined_rows
      AND a.quarantined_rows = e.expected_quarantined THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a ON e.source = a.source AND e.file = a.file
ORDER BY source, file;

-- 2. The quarantine tables against the QUARANTINED entries, matched on file and values as
--    received. Expected: 9 rows per delta, all OK. A row that is only on one side shows as
--    MISSING or UNEXPECTED.
WITH manifests AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING, reason_code: STRING,
      expected_outcome: STRING, record: MAP<STRING, STRING>>>'
  )
),
expected AS (
  SELECT entry.source AS source, entry.file AS file, entry.reason_code AS reason_code,
    CASE entry.source
      WHEN 'supplier_invoice' THEN concat_ws('|',
        coalesce(entry.record['invoice_id'], '-'), coalesce(entry.record['po_id'], '-'),
        entry.record['supplier_id'], entry.record['invoice_date'], entry.record['due_date'],
        CAST(try_cast(entry.record['amount'] AS DECIMAL(18,2)) AS STRING),
        entry.record['status'])
      ELSE concat_ws('|',
        coalesce(entry.record['payment_id'], '-'), entry.record['invoice_id'],
        entry.record['payment_date'],
        CAST(try_cast(entry.record['amount'] AS DECIMAL(18,2)) AS STRING),
        entry.record['payment_method'])
    END AS record_values
  FROM manifests
  WHERE entry.source IN ('supplier_invoice', 'invoice_payment')
    AND entry.expected_outcome = 'QUARANTINED'
),
actual AS (
  SELECT 'supplier_invoice' AS source,
    regexp_extract(_source_file, '[^/]+/[^/]+$', 0) AS file, reason_code, reason_detail,
    concat_ws('|', coalesce(invoice_id, '-'), coalesce(po_id, '-'), supplier_id, invoice_date,
      due_date, CAST(try_cast(amount AS DECIMAL(18,2)) AS STRING), status) AS record_values
  FROM procurement.dev_silver.quarantine_supplier_invoice
  UNION ALL
  SELECT 'invoice_payment', regexp_extract(_source_file, '[^/]+/[^/]+$', 0), reason_code,
    reason_detail,
    concat_ws('|', coalesce(payment_id, '-'), invoice_id, CAST(payment_date AS STRING),
      CAST(amount AS STRING), payment_method)
  FROM procurement.dev_silver.quarantine_invoice_payment
)
SELECT coalesce(e.source, a.source) AS source, coalesce(e.file, a.file) AS file,
  coalesce(e.record_values, a.record_values) AS record_values,
  e.reason_code AS expected_reason, a.reason_code AS actual_reason, a.reason_detail,
  CASE
    WHEN a.file IS NULL THEN 'MISSING'
    WHEN e.file IS NULL THEN 'UNEXPECTED'
    WHEN a.reason_code = e.reason_code THEN 'OK'
    ELSE 'WRONG_REASON'
  END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a
  ON e.source = a.source AND e.file = a.file AND e.record_values = a.record_values
ORDER BY source, file, expected_reason;

-- 3. DEDUPED entries: both copies pass the checks, silver keeps one, none is quarantined.
--    Expected: 2 rows per delta with 2 / 1 / 0, all OK.
WITH manifests AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING,
      expected_outcome: STRING, record: MAP<STRING, STRING>>>'
  )
),
duplicates AS (
  SELECT entry.source AS source, entry.file AS file,
    coalesce(entry.record['invoice_id'], '') AS invoice_id,
    entry.record['payment_id'] AS payment_id
  FROM manifests
  WHERE entry.source IN ('supplier_invoice', 'invoice_payment')
    AND entry.expected_outcome = 'DEDUPED'
),
keyed AS (
  SELECT 'supplier_invoice' AS source, 'clean' AS side, invoice_id AS key, _source_file
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  UNION ALL
  SELECT 'supplier_invoice', 'silver', invoice_id, _source_file
  FROM procurement.dev_silver.supplier_invoice
  UNION ALL
  SELECT 'supplier_invoice', 'quarantine', invoice_id, _source_file
  FROM procurement.dev_silver.quarantine_supplier_invoice
  UNION ALL
  SELECT 'invoice_payment', 'clean', payment_id, _source_file
  FROM procurement.dev_silver.silver_invoice_payment_clean
  UNION ALL
  SELECT 'invoice_payment', 'silver', payment_id, _source_file
  FROM procurement.dev_silver.invoice_payment
  UNION ALL
  SELECT 'invoice_payment', 'quarantine', payment_id, _source_file
  FROM procurement.dev_silver.quarantine_invoice_payment
),
counted AS (
  -- Silver is counted over all files: a later update of the key replaces the row.
  SELECT d.source, d.file,
    CASE d.source WHEN 'supplier_invoice' THEN d.invoice_id ELSE d.payment_id END AS key,
    count_if(k.side = 'clean'
      AND regexp_extract(k._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_clean,
    count_if(k.side = 'silver') AS in_silver,
    count_if(k.side = 'quarantine'
      AND regexp_extract(k._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_quarantine
  FROM duplicates AS d
  LEFT JOIN keyed AS k
    ON k.source = d.source
      AND k.key = CASE d.source WHEN 'supplier_invoice' THEN d.invoice_id ELSE d.payment_id END
  GROUP BY ALL
)
SELECT *,
  CASE WHEN in_clean = 2 AND in_silver = 1 AND in_quarantine = 0 THEN 'OK' ELSE 'CHECK' END
    AS result
FROM counted
ORDER BY source, file;

-- 4. One row per key, and it is the record with the highest sequence value among the clean
--    rows: updated_at for invoices (status updates are applied), the file time for payments.
--    Expected: 2 rows, all OK, with 0 different rows.
WITH invoice_latest AS (
  SELECT invoice_id,
    max_by(struct(po_id, supplier_id, invoice_date, due_date, currency_code, amount, tax_amount,
      status, updated_at), updated_at) AS latest
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  GROUP BY invoice_id
),
payment_latest AS (
  SELECT payment_id,
    max_by(struct(invoice_id, payment_date, amount, currency_code, payment_method),
      _file_modification_time) AS latest
  FROM procurement.dev_silver.silver_invoice_payment_clean
  GROUP BY payment_id
),
compared AS (
  SELECT 'supplier_invoice' AS source, s.invoice_id AS silver_key, l.invoice_id AS clean_key,
    struct(s.po_id, s.supplier_id, s.invoice_date, s.due_date, s.currency_code, s.amount,
      s.tax_amount, s.status, s.updated_at) <=> l.latest AS same
  FROM procurement.dev_silver.supplier_invoice AS s
  FULL OUTER JOIN invoice_latest AS l ON s.invoice_id = l.invoice_id
  UNION ALL
  SELECT 'invoice_payment', s.payment_id, l.payment_id,
    struct(s.invoice_id, s.payment_date, s.amount, s.currency_code, s.payment_method)
      <=> l.latest
  FROM procurement.dev_silver.invoice_payment AS s
  FULL OUTER JOIN payment_latest AS l ON s.payment_id = l.payment_id
)
SELECT source, count(silver_key) AS silver_rows, count(DISTINCT silver_key) AS silver_keys,
  count(DISTINCT clean_key) AS clean_keys, count_if(NOT same) AS different_rows,
  CASE
    WHEN count(silver_key) = count(DISTINCT silver_key)
      AND count(DISTINCT silver_key) = count(DISTINCT clean_key)
      AND count_if(NOT same) = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM compared
GROUP BY source
ORDER BY source;

-- 5. Out-of-order invoices (manifest expected_changes, effect IGNORED): the stale record
--    passed the checks, but silver has neither its updated_at nor its status. Silver is at
--    least as new as the record that was current when the stale one was sent.
--    Expected: 1 row per delta, all OK: INV-0000363 (delta 1) and INV-0000208 (delta 2).
WITH manifests AS (
  SELECT run, explode(expected_changes) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'run STRING, expected_changes ARRAY<STRUCT<source: STRING, file: STRING,
      expected_effect: STRING, record: MAP<STRING, STRING>,
      previous_record: MAP<STRING, STRING>>>'
  )
),
stale AS (
  SELECT run, entry.file AS file, entry.record['invoice_id'] AS invoice_id,
    CAST(entry.record['updated_at'] AS TIMESTAMP) AS stale_at,
    entry.record['status'] AS stale_status,
    CAST(entry.previous_record['updated_at'] AS TIMESTAMP) AS previous_at,
    entry.previous_record['status'] AS previous_status
  FROM manifests
  WHERE entry.source = 'supplier_invoice' AND entry.expected_effect = 'IGNORED'
),
measured AS (
  SELECT t.*, s.updated_at AS silver_at, s.status AS silver_status,
    (SELECT count(*) FROM procurement.dev_silver.silver_supplier_invoice_clean AS c
      WHERE c.invoice_id = t.invoice_id AND c.updated_at = t.stale_at
        AND regexp_extract(c._source_file, '[^/]+/[^/]+$', 0) = t.file) AS stale_in_clean
  FROM stale AS t
  LEFT JOIN procurement.dev_silver.supplier_invoice AS s ON s.invoice_id = t.invoice_id
)
SELECT *,
  CASE
    WHEN stale_in_clean = 1 AND silver_at >= previous_at
      -- A later valid update may have moved the status on.
      AND (silver_at > previous_at OR silver_status = previous_status) THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM measured
ORDER BY run;

-- 6. XML and Parquet values arrive intact: day0 totals of the generator (scale small,
--    seed 42), and nothing in the rescued data of any file.
--    Expected: 2 rows, all OK: 400 invoices (16 without PoId), 350 payments.
WITH actual AS (
  SELECT 'supplier_invoice' AS source, count(*) AS day0_rows, count_if(po_id IS NULL) AS no_po,
    sum(amount) AS amount, sum(tax_amount) AS tax_amount,
    (SELECT count(_rescued_data) FROM procurement.dev_bronze.bronze_supplier_invoice) AS rescued
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  WHERE _source_file LIKE '%_20251231_%'
  UNION ALL
  SELECT 'invoice_payment', count(*), 0, sum(amount), 0,
    (SELECT count(_rescued_data) FROM procurement.dev_bronze.bronze_invoice_payment)
  FROM procurement.dev_silver.silver_invoice_payment_clean
  WHERE _source_file LIKE '%_20251231_%'
),
expected AS (
  SELECT * FROM VALUES
    ('supplier_invoice', 400, 16, 67158965.41, 6803116.48),
    ('invoice_payment', 350, 0, 55313765.72, 0)
    AS t(source, day0_rows, no_po, amount, tax_amount)
)
SELECT source, a.day0_rows, a.no_po, a.amount, a.tax_amount, a.rescued,
  CASE
    WHEN a.day0_rows = e.day0_rows AND a.no_po = e.no_po AND a.amount = e.amount
      AND a.tax_amount = e.tax_amount AND a.rescued = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (source)
ORDER BY source;

-- 7. Total row counts after day0 + delta 1, or after day0 + delta 1 + delta 2. The last delta
--    is taken from the manifests in the Volume.
--    Expected: 2 rows, all OK.
WITH loaded AS (
  SELECT max(day) AS last_day
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'day INT'
  )
),
expected AS (
  SELECT t.* FROM VALUES
    (1, 'supplier_invoice', 420, 414, 6, 404),
    (1, 'invoice_payment', 358, 355, 3, 354),
    (2, 'supplier_invoice', 440, 428, 12, 408),
    (2, 'invoice_payment', 366, 360, 6, 358)
    AS t(day, source, bronze_rows, clean_rows, quarantined_rows, silver_rows)
  JOIN loaded ON t.day = loaded.last_day
),
actual AS (
  SELECT 'supplier_invoice' AS source,
    (SELECT count(*) FROM procurement.dev_bronze.bronze_supplier_invoice) AS bronze_rows,
    (SELECT count(*) FROM procurement.dev_silver.silver_supplier_invoice_clean) AS clean_rows,
    (SELECT count(*) FROM procurement.dev_silver.quarantine_supplier_invoice)
      AS quarantined_rows,
    (SELECT count(*) FROM procurement.dev_silver.supplier_invoice) AS silver_rows
  UNION ALL
  SELECT 'invoice_payment',
    (SELECT count(*) FROM procurement.dev_bronze.bronze_invoice_payment),
    (SELECT count(*) FROM procurement.dev_silver.silver_invoice_payment_clean),
    (SELECT count(*) FROM procurement.dev_silver.quarantine_invoice_payment),
    (SELECT count(*) FROM procurement.dev_silver.invoice_payment)
)
SELECT source, a.bronze_rows, a.clean_rows, a.quarantined_rows, a.silver_rows,
  CASE
    WHEN a.bronze_rows = e.bronze_rows AND a.clean_rows = e.clean_rows
      AND a.quarantined_rows = e.quarantined_rows AND a.silver_rows = e.silver_rows THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (source)
ORDER BY source;
