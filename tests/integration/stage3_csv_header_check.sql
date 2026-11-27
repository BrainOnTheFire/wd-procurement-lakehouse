-- Does Auto Loader match CSV columns by header name or by position? (dev target)
-- Run after loading the supplier file that has no supplier_id column (its first column).
-- By name:     supplier_id is NULL and every other column holds its own values.
-- By position: values move one column to the left: supplier_id gets the supplier name,
--              and updated_at is NULL.
-- Expected: 5 rows. Any verdict other than BY_NAME needs a look at the whole row.
SELECT
  CASE
    WHEN supplier_id IS NULL AND status IN ('ACTIVE', 'ON_HOLD', 'INACTIVE')
      AND updated_at LIKE '2025-12-31T%' THEN 'BY_NAME'
    WHEN supplier_id IS NOT NULL AND supplier_id NOT LIKE 'SUP-%' AND updated_at IS NULL
      THEN 'POSITIONAL'
    ELSE 'OTHER'
  END AS verdict,
  supplier_id, supplier_name, tax_id, status, contact_email, updated_at, _rescued_data
FROM procurement.dev_bronze.bronze_supplier
WHERE _source_file LIKE '%/supplier_20251231_230001.csv';
