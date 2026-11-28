-- Stage 6 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: scale small, seed 42, after day0 + delta 1 (+ delta 2, + delta 3) have gone through the
-- pipeline. Expected values come from the manifests and from the clean tables, except in
-- queries 7 and 10.
-- Every manifest in the Volume must belong to a run that the pipeline has loaded; query 1
-- shows whether that is so.
-- To prove that stale records are ignored across pipeline updates, load a later delta in an
-- update of its own and run the checks again.

-- 1. Per file: the manifest's records = bronze = clean + quarantine, and the quarantined rows
--    are as many as the manifest's QUARANTINED entries.
--    Expected: 3 rows per run (day0 and each delta), all OK. A delta file has 6 quarantined
--    purchase orders, 6 quarantined invoices or 3 quarantined payments.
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
  WHERE entry.source IN ('purchase_order', 'supplier_invoice', 'invoice_payment')
),
counted AS (
  SELECT 'purchase_order' AS source, 'bronze' AS side, _source_file
  FROM procurement.dev_bronze.bronze_purchase_order
  UNION ALL
  SELECT 'purchase_order', 'clean', _source_file
  FROM procurement.dev_silver.silver_purchase_order_clean
  UNION ALL
  SELECT 'purchase_order', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_purchase_order
  UNION ALL
  SELECT 'supplier_invoice', 'bronze', _source_file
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

-- 2. The invoice and payment quarantine tables against the QUARANTINED entries, matched on
--    file and values as received. Expected: 9 rows per delta, all OK. A row that is only on one side shows as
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

-- 3. quarantine_purchase_order against the QUARANTINED entries: one row per rejected PO, with
--    all of its lines. Matched on file, header values and every line as received.
--    Expected: 6 rows per delta (NULL_KEY, BAD_TYPE, BAD_ENUM, OUT_OF_RANGE, RULE_VIOLATION,
--    UNKNOWN_FK), all OK.
WITH manifests AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING, reason_code: STRING,
      expected_outcome: STRING, record: STRUCT<po_id: STRING, supplier_id: STRING,
      order_date: STRING, status: STRING, updated_at: STRING,
      lines: ARRAY<STRUCT<line_no: STRING, spend_category_id: STRING, quantity: STRING,
      unit_price: STRING, line_amount: STRING>>>>>'
  )
),
expected AS (
  SELECT entry.file AS file, entry.reason_code AS reason_code,
    concat_ws('|', coalesce(entry.record.po_id, '-'), entry.record.supplier_id,
      entry.record.order_date, entry.record.status, entry.record.updated_at,
      concat_ws(';', transform(entry.record.lines, l -> concat_ws(':', l.line_no,
        l.spend_category_id, CAST(try_cast(l.quantity AS DECIMAL(12,2)) AS STRING),
        CAST(try_cast(l.unit_price AS DECIMAL(18,2)) AS STRING),
        CAST(try_cast(l.line_amount AS DECIMAL(18,2)) AS STRING))))) AS record_values
  FROM manifests
  WHERE entry.source = 'purchase_order' AND entry.expected_outcome = 'QUARANTINED'
),
actual AS (
  SELECT regexp_extract(_source_file, '[^/]+/[^/]+$', 0) AS file, reason_code, reason_detail,
    concat_ws('|', coalesce(po_id, '-'), supplier_id, order_date, status, updated_at,
      concat_ws(';', transform(lines, l -> concat_ws(':', l.line_no, l.spend_category_id,
        CAST(try_cast(l.quantity AS DECIMAL(12,2)) AS STRING),
        CAST(try_cast(l.unit_price AS DECIMAL(18,2)) AS STRING),
        CAST(try_cast(l.line_amount AS DECIMAL(18,2)) AS STRING))))) AS record_values
  FROM procurement.dev_silver.quarantine_purchase_order
)
SELECT coalesce(e.file, a.file) AS file,
  coalesce(e.record_values, a.record_values) AS record_values,
  e.reason_code AS expected_reason, a.reason_code AS actual_reason, a.reason_detail,
  CASE
    WHEN a.file IS NULL THEN 'MISSING'
    WHEN e.file IS NULL THEN 'UNEXPECTED'
    WHEN a.reason_code = e.reason_code THEN 'OK'
    ELSE 'WRONG_REASON'
  END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a ON e.file = a.file AND e.record_values = a.record_values
ORDER BY file, expected_reason;

-- 4. DEDUPED entries: both copies pass the checks, silver keeps one, none is quarantined.
--    Expected: 3 rows per delta with 2 / 1 / 0, all OK. (Duplicated PO lines: query 5.)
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
    entry.record[CASE entry.source
      WHEN 'purchase_order' THEN 'po_id'
      WHEN 'supplier_invoice' THEN 'invoice_id'
      ELSE 'payment_id'
    END] AS key
  FROM manifests
  WHERE entry.source IN ('purchase_order', 'supplier_invoice', 'invoice_payment')
    AND entry.expected_outcome = 'DEDUPED'
),
keyed AS (
  SELECT 'purchase_order' AS source, 'clean' AS side, po_id AS key, _source_file
  FROM procurement.dev_silver.silver_purchase_order_clean
  UNION ALL
  SELECT 'purchase_order', 'silver', po_id, _source_file
  FROM procurement.dev_silver.purchase_order
  UNION ALL
  SELECT 'purchase_order', 'quarantine', po_id, _source_file
  FROM procurement.dev_silver.quarantine_purchase_order
  UNION ALL
  SELECT 'supplier_invoice', 'clean', invoice_id, _source_file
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
  SELECT d.source, d.file, d.key,
    count_if(k.side = 'clean'
      AND regexp_extract(k._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_clean,
    count_if(k.side = 'silver') AS in_silver,
    count_if(k.side = 'quarantine'
      AND regexp_extract(k._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_quarantine
  FROM duplicates AS d
  LEFT JOIN keyed AS k ON k.source = d.source AND k.key = d.key
  GROUP BY ALL
)
SELECT *,
  CASE WHEN in_clean = 2 AND in_silver = 1 AND in_quarantine = 0 THEN 'OK' ELSE 'CHECK' END
    AS result
FROM counted
ORDER BY source, file;

-- 5. One row per key, and it is the record with the highest sequence value among the clean
--    rows: updated_at for purchase orders, their lines and invoices (status updates are
--    applied), the file time for payments.
--    Expected: 4 rows, all OK, with 0 different rows.
WITH order_latest AS (
  SELECT po_id AS key,
    to_json(max_by(struct(supplier_id, cost_center_id, order_date, currency_code, status,
      buyer_name, total_amount, updated_at), updated_at)) AS latest
  FROM procurement.dev_silver.silver_purchase_order_clean
  GROUP BY po_id
),
line_latest AS (
  SELECT concat(po_id, '/', line.line_no) AS key,
    to_json(max_by(struct(line.spend_category_id, line.item_description, line.quantity,
      line.unit_price, line.line_amount, updated_at), updated_at)) AS latest
  FROM (
    SELECT po_id, updated_at, explode(lines) AS line
    FROM procurement.dev_silver.silver_purchase_order_clean
  )
  GROUP BY ALL
),
invoice_latest AS (
  SELECT invoice_id AS key,
    to_json(max_by(struct(po_id, supplier_id, invoice_date, due_date, currency_code, amount,
      tax_amount, status, updated_at), updated_at)) AS latest
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  GROUP BY invoice_id
),
payment_latest AS (
  SELECT payment_id AS key,
    to_json(max_by(struct(invoice_id, payment_date, amount, currency_code, payment_method),
      _file_modification_time)) AS latest
  FROM procurement.dev_silver.silver_invoice_payment_clean
  GROUP BY payment_id
),
latest AS (
  SELECT 'purchase_order' AS source, * FROM order_latest
  UNION ALL
  SELECT 'purchase_order_line', * FROM line_latest
  UNION ALL
  SELECT 'supplier_invoice', * FROM invoice_latest
  UNION ALL
  SELECT 'invoice_payment', * FROM payment_latest
),
silver AS (
  SELECT 'purchase_order' AS source, po_id AS key,
    to_json(struct(supplier_id, cost_center_id, order_date, currency_code, status, buyer_name,
      total_amount, updated_at)) AS stored
  FROM procurement.dev_silver.purchase_order
  UNION ALL
  SELECT 'purchase_order_line', concat(po_id, '/', line_no),
    to_json(struct(spend_category_id, item_description, quantity, unit_price, line_amount,
      updated_at))
  FROM procurement.dev_silver.purchase_order_line
  UNION ALL
  SELECT 'supplier_invoice', invoice_id,
    to_json(struct(po_id, supplier_id, invoice_date, due_date, currency_code, amount,
      tax_amount, status, updated_at))
  FROM procurement.dev_silver.supplier_invoice
  UNION ALL
  SELECT 'invoice_payment', payment_id,
    to_json(struct(invoice_id, payment_date, amount, currency_code, payment_method))
  FROM procurement.dev_silver.invoice_payment
)
SELECT source, count(s.key) AS silver_rows, count(DISTINCT s.key) AS silver_keys,
  count(DISTINCT l.key) AS clean_keys,
  count_if(NOT (s.stored <=> l.latest)) AS different_rows,
  CASE
    WHEN count(s.key) = count(DISTINCT s.key) AND count(DISTINCT s.key) = count(DISTINCT l.key)
      AND count_if(NOT (s.stored <=> l.latest)) = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM silver AS s
FULL OUTER JOIN latest AS l USING (source, key)
GROUP BY source
ORDER BY source;

-- 6. Out-of-order records (manifest expected_changes, effect IGNORED): the stale record passed
--    the checks, but silver has neither its updated_at nor its status. Silver is at least as
--    new as the record that was current when the stale one was sent. For a PO the same holds
--    for each of its lines.
--    Expected: 2 rows per delta, all OK: PO-0000349 and INV-0000363 (delta 1), PO-0000248 and
--    INV-0000208 (delta 2), PO-0000319 and INV-0000129 (delta 3).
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
  SELECT run, entry.source AS source, entry.file AS file,
    entry.record[IF(entry.source = 'purchase_order', 'po_id', 'invoice_id')] AS key,
    CAST(entry.record['updated_at'] AS TIMESTAMP) AS stale_at,
    entry.record['status'] AS stale_status,
    CAST(entry.previous_record['updated_at'] AS TIMESTAMP) AS previous_at,
    entry.previous_record['status'] AS previous_status
  FROM manifests
  WHERE entry.source IN ('purchase_order', 'supplier_invoice')
    AND entry.expected_effect = 'IGNORED'
),
clean AS (
  SELECT 'purchase_order' AS source, po_id AS key, updated_at, status, _source_file
  FROM procurement.dev_silver.silver_purchase_order_clean
  UNION ALL
  SELECT 'supplier_invoice', invoice_id, updated_at, status, _source_file
  FROM procurement.dev_silver.silver_supplier_invoice_clean
),
current_rows AS (
  SELECT 'purchase_order' AS source, po_id AS key, updated_at, status
  FROM procurement.dev_silver.purchase_order
  UNION ALL
  SELECT 'supplier_invoice', invoice_id, updated_at, status
  FROM procurement.dev_silver.supplier_invoice
),
measured AS (
  SELECT t.*, s.updated_at AS silver_at, s.status AS silver_status,
    (SELECT count(*) FROM clean AS c
      WHERE c.source = t.source AND c.key = t.key AND c.updated_at = t.stale_at
        AND c.status = t.stale_status
        AND regexp_extract(c._source_file, '[^/]+/[^/]+$', 0) = t.file) AS stale_in_clean,
    (SELECT count(*) FROM procurement.dev_silver.purchase_order_line AS l
      WHERE t.source = 'purchase_order' AND l.po_id = t.key) AS silver_lines,
    (SELECT count(*) FROM procurement.dev_silver.purchase_order_line AS l
      WHERE t.source = 'purchase_order' AND l.po_id = t.key
        AND l.updated_at < t.previous_at) AS older_lines
  FROM stale AS t
  LEFT JOIN current_rows AS s ON s.source = t.source AND s.key = t.key
)
SELECT *,
  CASE
    WHEN stale_in_clean = 1 AND silver_at >= previous_at
      -- A later valid update may have moved the status on.
      AND (silver_at > previous_at OR silver_status = previous_status)
      AND older_lines = 0 AND (source != 'purchase_order' OR silver_lines > 0) THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM measured
ORDER BY run, source;

-- 7. XML, nested JSON and Parquet values arrive intact: day0 totals of the generator (scale
--    small, seed 42), and nothing in the rescued data of any file.
--    Expected: 4 rows, all OK: 500 orders with 1516 lines, 400 invoices (16 without PoId),
--    350 payments. total_1..3 are: orders: total_amount; lines: line_amount, quantity,
--    unit_price; invoices: amount, tax_amount; payments: amount.
WITH day0_lines AS (
  SELECT explode(lines) AS line
  FROM procurement.dev_silver.silver_purchase_order_clean
  WHERE _source_file LIKE '%_20251231_%'
),
actual AS (
  SELECT 'purchase_order' AS source, count(*) AS day0_rows, 0 AS no_po,
    sum(total_amount) AS total_1, 0 AS total_2, 0 AS total_3,
    (SELECT count(_rescued_data) FROM procurement.dev_bronze.bronze_purchase_order) AS rescued
  FROM procurement.dev_silver.silver_purchase_order_clean
  WHERE _source_file LIKE '%_20251231_%'
  UNION ALL
  SELECT 'purchase_order_line', count(*), 0, sum(line.line_amount), sum(line.quantity),
    sum(line.unit_price), 0
  FROM day0_lines
  UNION ALL
  SELECT 'supplier_invoice', count(*), count_if(po_id IS NULL), sum(amount), sum(tax_amount), 0,
    (SELECT count(_rescued_data) FROM procurement.dev_bronze.bronze_supplier_invoice)
  FROM procurement.dev_silver.silver_supplier_invoice_clean
  WHERE _source_file LIKE '%_20251231_%'
  UNION ALL
  SELECT 'invoice_payment', count(*), 0, sum(amount), 0, 0,
    (SELECT count(_rescued_data) FROM procurement.dev_bronze.bronze_invoice_payment)
  FROM procurement.dev_silver.silver_invoice_payment_clean
  WHERE _source_file LIKE '%_20251231_%'
),
expected AS (
  SELECT * FROM VALUES
    ('purchase_order', 500, 0, 93220898.46, 0, 0),
    ('purchase_order_line', 1516, 0, 93220898.46, 375591, 382263.17),
    ('supplier_invoice', 400, 16, 67158965.41, 6803116.48, 0),
    ('invoice_payment', 350, 0, 55313765.72, 0, 0)
    AS t(source, day0_rows, no_po, total_1, total_2, total_3)
)
SELECT source, a.day0_rows, a.no_po, a.total_1, a.total_2, a.total_3, a.rescued,
  CASE
    WHEN a.day0_rows = e.day0_rows AND a.no_po = e.no_po AND a.total_1 = e.total_1
      AND a.total_2 = e.total_2 AND a.total_3 = e.total_3 AND a.rescued = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (source)
ORDER BY source;

-- 8. Header and lines agree: every PO has lines and total_amount is their sum; every line has
--    its PO and carries its updated_at; every invoice with a po_id has its PO in silver; no
--    line belongs to a PO that is only in quarantine.
--    Expected: 5 rows with 0 violations, all OK.
WITH sums AS (
  SELECT po_id, sum(line_amount) AS amount, min(updated_at) AS first_at,
    max(updated_at) AS last_at
  FROM procurement.dev_silver.purchase_order_line
  GROUP BY po_id
),
violations AS (
  SELECT 'order without lines or with another total' AS rule, count(*) AS violations
  FROM procurement.dev_silver.purchase_order AS o
  LEFT JOIN sums AS s ON s.po_id = o.po_id
  WHERE NOT (o.total_amount <=> s.amount)
  UNION ALL
  SELECT 'line without its order', count(*)
  FROM procurement.dev_silver.purchase_order_line AS l
  LEFT ANTI JOIN procurement.dev_silver.purchase_order AS o ON o.po_id = l.po_id
  UNION ALL
  SELECT 'line from another version of its order', count(*)
  FROM sums AS s
  JOIN procurement.dev_silver.purchase_order AS o ON o.po_id = s.po_id
  WHERE s.first_at != o.updated_at OR s.last_at != o.updated_at
  UNION ALL
  SELECT 'invoice without its order', count(*)
  FROM procurement.dev_silver.supplier_invoice AS i
  LEFT ANTI JOIN procurement.dev_silver.purchase_order AS o ON o.po_id = i.po_id
  WHERE i.po_id IS NOT NULL
  UNION ALL
  SELECT 'line of a quarantined-only order', count(*)
  FROM procurement.dev_silver.purchase_order_line AS l
  JOIN procurement.dev_silver.quarantine_purchase_order AS q ON q.po_id = l.po_id
  LEFT ANTI JOIN procurement.dev_silver.silver_purchase_order_clean AS c ON c.po_id = l.po_id
)
SELECT *, CASE WHEN violations = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM violations
ORDER BY rule;

-- 9. Total row counts, after any number of deltas. Bronze and quarantine totals come from all
--    manifests, clean is what is left, and silver has one row per key of clean. The rows of
--    purchase_order_line count lines, which are inside arrays. A manifest holds the lines of
--    its rejected orders but no number of all lines, so bronze lines are not predicted.
--    Weaker than fixed totals: the silver counts are recalculated from clean.
--    Expected: 4 rows, all OK.
WITH manifests AS (
  SELECT files, rejections
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'files ARRAY<STRUCT<source: STRING, records: INT>>,
      rejections ARRAY<STRUCT<source: STRING, expected_outcome: STRING,
      record: STRUCT<lines: ARRAY<STRUCT<line_no: STRING>>>>>'
  )
),
sent AS (
  SELECT entry.source AS source, sum(entry.records) AS records
  FROM (SELECT explode(files) AS entry FROM manifests)
  GROUP BY ALL
),
rejected AS (
  SELECT entry.source AS source, count(*) AS records,
    -- greatest: the size of a missing array is -1 or NULL.
    sum(greatest(size(entry.record.lines), 0)) AS line_rows
  FROM (SELECT explode(rejections) AS entry FROM manifests)
  WHERE entry.expected_outcome = 'QUARANTINED'
  GROUP BY ALL
),
clean_lines AS (
  SELECT po_id, line.line_no AS line_no
  FROM (
    SELECT po_id, explode(lines) AS line
    FROM procurement.dev_silver.silver_purchase_order_clean
  )
),
actual AS (
  SELECT 'purchase_order' AS source,
    (SELECT count(*) FROM procurement.dev_bronze.bronze_purchase_order) AS bronze_rows,
    (SELECT count(*) FROM procurement.dev_silver.silver_purchase_order_clean) AS clean_rows,
    (SELECT count(*) FROM procurement.dev_silver.quarantine_purchase_order)
      AS quarantined_rows,
    (SELECT count(*) FROM procurement.dev_silver.purchase_order) AS silver_rows,
    (SELECT count(DISTINCT po_id) FROM procurement.dev_silver.silver_purchase_order_clean)
      AS clean_keys
  UNION ALL
  SELECT 'purchase_order_line',
    (SELECT sum(size(lines)) FROM procurement.dev_bronze.bronze_purchase_order),
    (SELECT count(*) FROM clean_lines),
    (SELECT sum(size(lines)) FROM procurement.dev_silver.quarantine_purchase_order),
    (SELECT count(*) FROM procurement.dev_silver.purchase_order_line),
    (SELECT count(DISTINCT po_id, line_no) FROM clean_lines)
  UNION ALL
  SELECT 'supplier_invoice',
    (SELECT count(*) FROM procurement.dev_bronze.bronze_supplier_invoice),
    (SELECT count(*) FROM procurement.dev_silver.silver_supplier_invoice_clean),
    (SELECT count(*) FROM procurement.dev_silver.quarantine_supplier_invoice),
    (SELECT count(*) FROM procurement.dev_silver.supplier_invoice),
    (SELECT count(DISTINCT invoice_id)
      FROM procurement.dev_silver.silver_supplier_invoice_clean)
  UNION ALL
  SELECT 'invoice_payment',
    (SELECT count(*) FROM procurement.dev_bronze.bronze_invoice_payment),
    (SELECT count(*) FROM procurement.dev_silver.silver_invoice_payment_clean),
    (SELECT count(*) FROM procurement.dev_silver.quarantine_invoice_payment),
    (SELECT count(*) FROM procurement.dev_silver.invoice_payment),
    (SELECT count(DISTINCT payment_id)
      FROM procurement.dev_silver.silver_invoice_payment_clean)
),
expected AS (
  SELECT s.source, s.records AS bronze_rows, r.records AS quarantined_rows
  FROM sent AS s
  LEFT JOIN rejected AS r ON r.source = s.source
  WHERE s.source IN ('purchase_order', 'supplier_invoice', 'invoice_payment')
  UNION ALL
  SELECT 'purchase_order_line', NULL, line_rows
  FROM rejected
  WHERE source = 'purchase_order'
)
SELECT source, e.bronze_rows AS expected_bronze, a.bronze_rows, a.clean_rows,
  e.quarantined_rows AS expected_quarantined, a.quarantined_rows, a.clean_keys, a.silver_rows,
  CASE
    WHEN (e.bronze_rows IS NULL OR a.bronze_rows = e.bronze_rows)
      AND a.quarantined_rows = e.quarantined_rows
      AND a.bronze_rows = a.clean_rows + a.quarantined_rows
      AND a.silver_rows = a.clean_keys AND a.silver_rows > 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (source)
ORDER BY source;

-- 10. Silver facts are typed and have no helper columns. Expected: 4 rows, all OK.
WITH actual AS (
  SELECT table_name,
    concat_ws(', ', transform(
      sort_array(collect_list(struct(ordinal_position, column_name, data_type))),
      c -> concat(c.column_name, ' ', c.data_type)
    )) AS columns
  FROM procurement.information_schema.columns
  WHERE table_schema = 'dev_silver'
    AND table_name IN ('purchase_order', 'purchase_order_line', 'supplier_invoice',
      'invoice_payment')
  GROUP BY table_name
),
expected AS (
  SELECT * FROM VALUES
    ('purchase_order', 'po_id STRING, supplier_id STRING, cost_center_id STRING, '
      || 'order_date DATE, currency_code STRING, status STRING, buyer_name STRING, '
      || 'updated_at TIMESTAMP, _source_file STRING, _ingested_at TIMESTAMP, '
      || 'total_amount DECIMAL'),
    ('purchase_order_line', 'po_id STRING, line_no INT, spend_category_id STRING, '
      || 'item_description STRING, quantity DECIMAL, unit_price DECIMAL, '
      || 'line_amount DECIMAL, updated_at TIMESTAMP, _source_file STRING, '
      || '_ingested_at TIMESTAMP'),
    ('supplier_invoice', 'invoice_id STRING, po_id STRING, supplier_id STRING, '
      || 'invoice_date DATE, due_date DATE, currency_code STRING, amount DECIMAL, '
      || 'tax_amount DECIMAL, status STRING, updated_at TIMESTAMP, _source_file STRING, '
      || '_ingested_at TIMESTAMP'),
    ('invoice_payment', 'payment_id STRING, invoice_id STRING, payment_date DATE, '
      || 'amount DECIMAL, currency_code STRING, payment_method STRING, _source_file STRING, '
      || '_ingested_at TIMESTAMP')
    AS t(table_name, columns)
)
SELECT e.table_name, a.columns,
  CASE WHEN a.columns = e.columns THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
LEFT JOIN actual AS a ON a.table_name = e.table_name
ORDER BY e.table_name;
