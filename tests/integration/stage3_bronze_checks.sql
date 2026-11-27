-- Stage 3 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.

-- 1. Each bronze table against the day0 manifest. Run after the first and the second update.
--    Expected: 10 rows, all OK, and the same last_ingested_at after both updates.
--    null_values counts rows with a NULL where day0 always has a value. The checked columns
--    include JSON numbers, JSON booleans and nested fields, which are read as STRING.
WITH manifest AS (
  SELECT entry.source AS source, entry.records AS expected_rows
  FROM (
    SELECT explode(files) AS entry
    FROM read_files(
      '/Volumes/procurement/dev_ops/manifests/day0/expected_rejections.json',
      format => 'json',
      multiLine => true
    )
  )
),
bronze AS (
  SELECT 'currency' AS source, count(*) AS bronze_rows,
    count(_rescued_data) AS rescued_rows,
    count_if(currency_code IS NULL OR minor_units IS NULL OR is_active IS NULL) AS null_values,
    count_if(_source_file IS NULL OR _file_modification_time IS NULL) AS missing_metadata,
    max(_ingested_at) AS last_ingested_at
  FROM procurement.dev_bronze.bronze_currency
  UNION ALL
  SELECT 'payment_terms', count(*), count(_rescued_data),
    count_if(payment_terms_code IS NULL OR due_days IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_payment_terms
  UNION ALL
  SELECT 'exchange_rate', count(*), count(_rescued_data),
    count_if(rate_date IS NULL OR currency_code IS NULL OR rate_to_usd IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_exchange_rate
  UNION ALL
  SELECT 'location', count(*), count(_rescued_data),
    count_if(location_id IS NULL OR address.line1 IS NULL OR is_active IS NULL
      OR updated_at IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_location
  UNION ALL
  SELECT 'spend_category', count(*), count(_rescued_data),
    count_if(category_id IS NULL OR level IS NULL OR updated_at IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_spend_category
  UNION ALL
  SELECT 'supplier', count(*), count(_rescued_data),
    count_if(supplier_id IS NULL OR status IS NULL OR updated_at IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_supplier
  UNION ALL
  SELECT 'cost_center', count(*), count(_rescued_data),
    count_if(cost_center_id IS NULL OR owner.name IS NULL OR is_active IS NULL
      OR updated_at IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_cost_center
  UNION ALL
  SELECT 'purchase_order', count(*), count(_rescued_data),
    count_if(po_id IS NULL OR updated_at IS NULL OR lines IS NULL OR size(lines) = 0
      OR exists(lines, l -> l.line_no IS NULL OR l.quantity IS NULL OR l.unit_price IS NULL
        OR l.line_amount IS NULL)),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_purchase_order
  UNION ALL
  SELECT 'supplier_invoice', count(*), count(_rescued_data),
    count_if(InvoiceId IS NULL OR Amount IS NULL OR UpdatedAt IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_supplier_invoice
  UNION ALL
  SELECT 'invoice_payment', count(*), count(_rescued_data),
    count_if(payment_id IS NULL OR payment_date IS NULL OR amount IS NULL),
    count_if(_source_file IS NULL OR _file_modification_time IS NULL), max(_ingested_at)
  FROM procurement.dev_bronze.bronze_invoice_payment
)
SELECT source, m.expected_rows, b.bronze_rows, b.rescued_rows, b.null_values,
  b.missing_metadata, b.last_ingested_at,
  CASE
    WHEN b.bronze_rows = m.expected_rows AND b.rescued_rows = 0 AND b.null_values = 0
      AND b.missing_metadata = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM manifest AS m
FULL OUTER JOIN bronze AS b USING (source)
ORDER BY source;

-- 2. Rows written by the two latest updates. Run after the second update.
--    Expected: the second update (top row) wrote 0 rows, the first one 5705.
--    event_log(TABLE(...)) returns the log of the whole pipeline that owns the table.
SELECT origin.update_id,
  min(timestamp) AS first_event_at,
  sum(coalesce(CAST(details:flow_progress.metrics.num_output_rows AS BIGINT), 0))
    AS rows_written
FROM event_log(TABLE(procurement.dev_bronze.bronze_currency))
WHERE event_type = 'flow_progress'
GROUP BY origin.update_id
ORDER BY first_event_at DESC
LIMIT 2;
