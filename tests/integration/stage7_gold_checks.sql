-- Stage 7 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: scale small, seed 42, after day0 + delta 1 + delta 2 + delta 3 have gone through the
-- pipeline. Queries 2 and 4 hold fixed values: the rows about single invoices stay valid after
-- later deltas, the count of the supplier's invoices and the totals only after delta 3 (their
-- rows disappear otherwise). tests/unit/generator/test_pit_showcase.py pins them.
--
-- The checks recalculate gold from silver in their own way instead of repeating the queries of
-- marts.py and fct_spend.sql. The SQL warehouse has its own session time zone, so the UTC day of a timestamp is
-- computed without it: date_from_unix_date(floor(unix_timestamp(t) / 86400)).

-- 1. fct_spend has one row per silver invoice, with its values, and nothing is missing. Each
--    dimension version is the latest one that had started on the business date, in UTC days
--    (versions have no gaps, query 4 of stage 5), and the row carries its attributes.
--    Expected: 9 rows with 0 violations, all OK.
WITH fct AS (
  SELECT * FROM procurement.dev_gold.fct_spend
),
supplier_latest AS (
  SELECT f.invoice_id,
    max_by(struct(s.__START_AT AS start_at, s.supplier_name, s.country_code,
      s.spend_category_id, s.payment_terms_code), s.__START_AT) AS version
  FROM fct AS f
  JOIN procurement.dev_silver.supplier AS s
    ON s.supplier_id = f.supplier_id
      AND date_from_unix_date(CAST(floor(unix_timestamp(s.__START_AT) / 86400) AS INT))
        <= f.invoice_date
  GROUP BY f.invoice_id
),
cost_center_latest AS (
  SELECT f.invoice_id,
    max_by(struct(c.__START_AT AS start_at, c.cost_center_name), c.__START_AT) AS version
  FROM fct AS f
  JOIN procurement.dev_silver.cost_center AS c
    ON c.cost_center_id = f.cost_center_id
      AND date_from_unix_date(CAST(floor(unix_timestamp(c.__START_AT) / 86400) AS INT))
        <= f.order_date
  GROUP BY f.invoice_id
),
violations AS (
  SELECT 'invoice_id is not unique' AS rule, count(*) - count(DISTINCT invoice_id) AS violations
  FROM fct
  UNION ALL
  SELECT 'invoice missing, extra or with other values', count(*)
  FROM fct AS f
  FULL OUTER JOIN procurement.dev_silver.supplier_invoice AS i ON i.invoice_id = f.invoice_id
  WHERE NOT (f.invoice_id <=> i.invoice_id AND f.po_id <=> i.po_id
    AND f.supplier_id <=> i.supplier_id AND f.invoice_date <=> i.invoice_date
    AND f.due_date <=> i.due_date AND f.currency_code <=> i.currency_code
    AND f.amount <=> i.amount AND f.tax_amount <=> i.tax_amount AND f.status <=> i.status
    AND f.invoice_month <=> CAST(date_trunc('MONTH', i.invoice_date) AS DATE))
  UNION ALL
  SELECT 'no supplier version, terms or rate', count(*)
  FROM fct
  WHERE supplier_version_start IS NULL OR payment_terms_due_days IS NULL OR rate_to_usd IS NULL
  UNION ALL
  SELECT 'another supplier version than that of invoice_date', count(*)
  FROM fct AS f
  LEFT JOIN supplier_latest AS l ON l.invoice_id = f.invoice_id
  WHERE NOT (f.supplier_version_start <=> l.version.start_at
    AND f.supplier_name <=> l.version.supplier_name
    AND f.supplier_country_code <=> l.version.country_code
    AND f.spend_category_id <=> l.version.spend_category_id
    AND f.payment_terms_code <=> l.version.payment_terms_code)
  UNION ALL
  SELECT 'terms days or due date do not follow from the code', count(*)
  FROM fct AS f
  LEFT JOIN procurement.dev_silver.payment_terms AS t
    ON t.payment_terms_code = f.payment_terms_code
  WHERE NOT (f.payment_terms_due_days <=> t.due_days
    AND f.terms_due_date <=> date_add(f.invoice_date, t.due_days))
  UNION ALL
  SELECT 'order_date or cost center id not those of the order', count(*)
  FROM fct AS f
  LEFT JOIN procurement.dev_silver.purchase_order AS o ON o.po_id = f.po_id
  WHERE NOT (f.order_date <=> o.order_date AND f.cost_center_id <=> o.cost_center_id)
  UNION ALL
  SELECT 'PO invoice without a cost center version, or non-PO with one', count(*)
  FROM fct
  WHERE (po_id IS NOT NULL) != (cost_center_version_start IS NOT NULL)
  UNION ALL
  SELECT 'another cost center version than that of order_date', count(*)
  FROM fct AS f
  LEFT JOIN cost_center_latest AS l ON l.invoice_id = f.invoice_id
  WHERE NOT (f.cost_center_version_start <=> l.version.start_at
    AND f.cost_center_name <=> l.version.cost_center_name)
  UNION ALL
  -- The checks above would pass on an empty table.
  SELECT 'fct_spend is empty', IF(count(*) = 0, 1, 0)
  FROM fct
)
SELECT *, CASE WHEN violations = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM violations
ORDER BY rule;

-- 2. The point-in-time join (DoD): SUP-00019 changed from NET15 to NET30 in delta 2. Its
--    invoices from before keep NET15, and INV-0000411 of delta 3 has NET30. terms_if_current
--    is the control: a join to the current version only would give NET30 on every invoice.
--    Expected: 3 rows, all OK.
--      before the change: 20 invoices, 2370494.50 USD, all NET15
--      INV-0000411: 2026-01-03, 225090.45 CAD x 0.73021900 = 164365.32 USD, NET30, terms due
--        2026-02-02, which is also the due_date that the generator gave it
--      all invoices of the supplier: 21 (only after delta 3)
WITH loaded AS (
  SELECT max(day) AS last_day
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'day INT'
  )
),
current_terms AS (
  SELECT payment_terms_code AS terms_if_current
  FROM procurement.dev_silver.supplier
  WHERE supplier_id = 'SUP-00019' AND __END_AT IS NULL
),
mine AS (
  SELECT * FROM procurement.dev_gold.fct_spend WHERE supplier_id = 'SUP-00019'
),
before_change AS (
  SELECT count(*) AS invoices, sum(amount_usd) AS amount_usd,
    array_join(array_sort(collect_set(payment_terms_code)), ',') AS terms_as_of,
    -- The version that these invoices use ends at the change.
    count_if(NOT EXISTS (
      SELECT 1 FROM procurement.dev_silver.supplier AS s
      WHERE s.supplier_id = m.supplier_id AND s.__START_AT = m.supplier_version_start
        AND s.__END_AT = TIMESTAMP '2026-01-02T21:48:56Z')) AS other_version
  FROM mine AS m
  WHERE invoice_date < DATE '2026-01-02'
),
expected_before AS (
  SELECT * FROM VALUES (20, 2370494.50) AS t(invoices, amount_usd)
)
SELECT 'before the change' AS what, b.invoices, b.amount_usd, b.terms_as_of,
  c.terms_if_current,
  CASE
    WHEN b.invoices = e.invoices AND b.amount_usd = e.amount_usd AND b.terms_as_of = 'NET15'
      AND b.other_version = 0 AND c.terms_if_current != b.terms_as_of THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM before_change AS b
CROSS JOIN expected_before AS e
CROSS JOIN current_terms AS c
UNION ALL
SELECT 'INV-0000411', count(m.invoice_id), max(m.amount_usd), max(m.payment_terms_code),
  max(c.terms_if_current),
  CASE
    WHEN count(m.invoice_id) = 1
      AND max(m.invoice_date) = DATE '2026-01-03' AND max(m.currency_code) = 'CAD'
      AND max(m.amount) = 225090.45 AND max(m.rate_to_usd) = 0.73021900
      AND max(m.amount_usd) = 164365.32 AND max(m.payment_terms_code) = 'NET30'
      AND max(m.terms_due_date) = DATE '2026-02-02' AND max(m.due_date) = DATE '2026-02-02'
      AND max(m.supplier_version_start) = TIMESTAMP '2026-01-02T21:48:56Z' THEN 'OK'
    ELSE 'CHECK'
  END
FROM current_terms AS c
LEFT JOIN mine AS m ON m.invoice_id = 'INV-0000411'
UNION ALL
SELECT 'all invoices after delta 3', count(*), sum(m.amount_usd),
  array_join(array_sort(collect_set(m.payment_terms_code)), ','), max(c.terms_if_current),
  CASE
    WHEN count(*) = 21 AND count_if(m.payment_terms_code = 'NET15') = 20 THEN 'OK'
    ELSE 'CHECK'
  END
FROM mine AS m
CROSS JOIN current_terms AS c
CROSS JOIN loaded AS l
WHERE l.last_day = 3
GROUP BY l.last_day
ORDER BY what DESC;

-- 3. Every planted payment-terms change of the manifests: the invoices dated within the
--    version that covered the previous record have the old terms, those within the version that
--    starts at the change have the new ones. A change takes effect on its UTC day. A stale
--    record that a later delta filed just before a change ends the old version earlier.
--    Expected: 1 row per delta, all OK, each with invoices before the change. After delta 3
--    only the change of delta 2 has invoices after it.
WITH manifests AS (
  SELECT run, explode(expected_changes) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'run STRING, expected_changes ARRAY<STRUCT<source: STRING, change_type: STRING,
      record: MAP<STRING, STRING>, previous_record: MAP<STRING, STRING>>>'
  )
),
changes AS (
  SELECT run, entry.record['supplier_id'] AS supplier_id,
    CAST(entry.record['updated_at'] AS TIMESTAMP) AS changed_at,
    -- The manifest writes UTC, so its first ten characters are the UTC day.
    CAST(left(entry.record['updated_at'], 10) AS DATE) AS change_day,
    CAST(entry.previous_record['updated_at'] AS TIMESTAMP) AS previous_at,
    entry.previous_record['payment_terms_code'] AS old_terms,
    entry.record['payment_terms_code'] AS new_terms
  FROM manifests
  WHERE entry.source = 'supplier' AND entry.change_type = 'PAYMENT_TERMS_CHANGE'
),
versions AS (
  SELECT supplier_id, __START_AT, __END_AT,
    date_from_unix_date(CAST(floor(unix_timestamp(__START_AT) / 86400) AS INT)) AS start_day,
    date_from_unix_date(CAST(floor(unix_timestamp(__END_AT) / 86400) AS INT)) AS end_day
  FROM procurement.dev_silver.supplier
),
sides AS (
  SELECT c.*, old.start_day AS old_from, least(old.end_day, c.change_day) AS old_until,
    new.end_day AS new_until,
    old.supplier_id IS NOT NULL AND new.supplier_id IS NOT NULL AS both_versions
  FROM changes AS c
  LEFT JOIN versions AS old
    ON old.supplier_id = c.supplier_id AND old.__START_AT <= c.previous_at
      AND c.previous_at < old.__END_AT AND old.__END_AT <= c.changed_at
  LEFT JOIN versions AS new
    ON new.supplier_id = c.supplier_id AND new.__START_AT = c.changed_at
),
measured AS (
  SELECT s.run, s.supplier_id, s.change_day, s.old_terms, s.new_terms, s.both_versions,
    count_if(f.invoice_date >= s.old_from AND f.invoice_date < s.old_until) AS before_rows,
    count_if(f.invoice_date >= s.old_from AND f.invoice_date < s.old_until
      AND NOT (f.payment_terms_code <=> s.old_terms)) AS wrong_before,
    count_if(f.invoice_date >= s.change_day
      AND (s.new_until IS NULL OR f.invoice_date < s.new_until)) AS after_rows,
    count_if(f.invoice_date >= s.change_day
      AND (s.new_until IS NULL OR f.invoice_date < s.new_until)
      AND NOT (f.payment_terms_code <=> s.new_terms)) AS wrong_after
  FROM sides AS s
  LEFT JOIN procurement.dev_gold.fct_spend AS f ON f.supplier_id = s.supplier_id
  GROUP BY ALL
)
SELECT *,
  CASE
    WHEN both_versions AND old_terms != new_terms AND before_rows > 0 AND wrong_before = 0
      AND wrong_after = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM measured
ORDER BY run;

-- 4. USD amounts are source amount x rate of the invoice date, rounded to cents; and the
--    totals of the generator after delta 3.
--    Expected: 2 rows, all OK: 0 rows with other amounts; after delta 3, 412 invoices and
--    46937706.28 USD net.
WITH loaded AS (
  SELECT max(day) AS last_day
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'day INT'
  )
),
recalculated AS (
  SELECT count_if(NOT (f.rate_to_usd <=> r.rate_to_usd
    AND f.amount_usd <=> round(f.amount * r.rate_to_usd, 2)
    AND f.tax_amount_usd <=> round(f.tax_amount * r.rate_to_usd, 2))) AS other_amounts
  FROM procurement.dev_gold.fct_spend AS f
  LEFT JOIN procurement.dev_silver.exchange_rate AS r
    ON r.rate_date = f.invoice_date AND r.currency_code = f.currency_code
),
totals AS (
  SELECT count(*) AS invoices, sum(amount_usd) AS amount_usd
  FROM procurement.dev_gold.fct_spend
),
expected_totals AS (
  SELECT * FROM VALUES (412, 46937706.28) AS t(invoices, amount_usd)
)
SELECT 'amounts against the rates' AS what, other_amounts AS rows_counted,
  CAST(NULL AS DECIMAL(28,2)) AS amount_usd,
  CASE WHEN other_amounts = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM recalculated
UNION ALL
SELECT 'totals after delta 3', t.invoices, t.amount_usd,
  CASE WHEN t.invoices = e.invoices AND t.amount_usd = e.amount_usd THEN 'OK' ELSE 'CHECK' END
FROM totals AS t
CROSS JOIN expected_totals AS e
CROSS JOIN loaded AS l
WHERE l.last_day = 3
ORDER BY what;

-- 5. supplier_payment_performance against a recalculation from silver invoices and payments.
--    Terms and rate come from fct_spend, which queries 1 to 4 check.
--    Expected: 1 row with 0 different rows, OK; the counts show that paid, late and open
--    invoices all occur.
WITH paid AS (
  SELECT i.invoice_id, i.supplier_id, i.invoice_date, i.status,
    i.amount + i.tax_amount AS total,
    coalesce(sum(p.amount), 0) AS paid_amount,
    max(p.payment_date) AS last_payment_date
  FROM procurement.dev_silver.supplier_invoice AS i
  LEFT JOIN procurement.dev_silver.invoice_payment AS p
    ON p.invoice_id = i.invoice_id AND p.currency_code = i.currency_code
  GROUP BY ALL
),
expected AS (
  SELECT p.supplier_id, CAST(date_trunc('MONTH', p.invoice_date) AS DATE) AS invoice_month,
    count(*) AS invoice_count,
    sum(IF(p.paid_amount >= p.total, 1, 0)) AS paid_invoice_count,
    CAST(avg(IF(p.paid_amount >= p.total, datediff(p.last_payment_date, p.invoice_date), NULL))
      AS DECIMAL(10,2)) AS avg_days_to_pay,
    sum(IF(p.paid_amount >= p.total AND p.last_payment_date <= f.terms_due_date, 1, 0))
      AS paid_on_time_count,
    sum(f.amount_usd + f.tax_amount_usd) AS invoiced_amount_usd,
    sum(IF(p.paid_amount >= p.total, 0.00,
      round((p.total - p.paid_amount) * f.rate_to_usd, 2))) AS open_amount_usd
  FROM paid AS p
  JOIN procurement.dev_gold.fct_spend AS f ON f.invoice_id = p.invoice_id
  WHERE p.status != 'VOID'
  GROUP BY ALL
),
names AS (
  SELECT supplier_id, supplier_name
  FROM procurement.dev_silver.supplier
  WHERE __END_AT IS NULL
),
compared AS (
  SELECT g.*,
    NOT (e.supplier_id <=> g.supplier_id AND e.invoice_month <=> g.invoice_month
      AND n.supplier_name <=> g.supplier_name
      AND e.invoice_count <=> g.invoice_count
      AND e.paid_invoice_count <=> g.paid_invoice_count
      AND e.avg_days_to_pay <=> g.avg_days_to_pay
      AND e.paid_on_time_count <=> g.paid_on_time_count
      AND CAST(round(100.0 * e.paid_on_time_count / nullif(e.paid_invoice_count, 0), 2)
        AS DECIMAL(5,2)) <=> g.paid_on_time_pct
      AND e.invoiced_amount_usd <=> g.invoiced_amount_usd
      AND e.open_amount_usd <=> g.open_amount_usd) AS different
  FROM expected AS e
  FULL OUTER JOIN procurement.dev_gold.supplier_payment_performance AS g
    ON g.supplier_id = e.supplier_id AND g.invoice_month = e.invoice_month
  LEFT JOIN names AS n ON n.supplier_id = e.supplier_id
),
measured AS (
  SELECT count(*) AS mart_rows,
    count(DISTINCT supplier_id, invoice_month) AS keys,
    count_if(different) AS different_rows,
    sum(invoice_count) AS invoices,
    sum(paid_invoice_count) AS paid,
    sum(paid_on_time_count) AS on_time,
    sum(open_amount_usd) AS open_usd
  FROM compared
)
SELECT *,
  CASE
    WHEN mart_rows > 0 AND mart_rows = keys AND different_rows = 0
      AND invoices = (SELECT count(*) FROM procurement.dev_silver.supplier_invoice
        WHERE status != 'VOID')
      AND on_time > 0 AND paid > on_time AND invoices > paid AND open_usd > 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM measured;

-- 6. spend_by_category_month. Per month and cost center: the top categories plus the NULL rows
--    give all committed and invoiced spend of the sources; every category is its direct spend
--    plus its children; the grain is unique; names and levels are the current ones.
--    Expected: 5 rows with 0 violations, all OK.
WITH mart AS (
  SELECT * FROM procurement.dev_gold.spend_by_category_month
),
categories AS (
  SELECT category_id, category_name, parent_category_id, level
  FROM procurement.dev_silver.spend_category
  WHERE __END_AT IS NULL
),
direct AS (
  SELECT CAST(date_trunc('MONTH', o.order_date) AS DATE) AS month,
    l.spend_category_id AS category_id, o.cost_center_id,
    round(l.line_amount * r.rate_to_usd, 2) AS committed, 0.00 AS invoiced
  FROM procurement.dev_silver.purchase_order AS o
  JOIN procurement.dev_silver.purchase_order_line AS l ON l.po_id = o.po_id
  JOIN procurement.dev_silver.exchange_rate AS r
    ON r.rate_date = o.order_date AND r.currency_code = o.currency_code
  WHERE o.status IN ('APPROVED', 'SENT', 'RECEIVED', 'CLOSED')
  UNION ALL
  SELECT invoice_month, spend_category_id, cost_center_id, 0.00, amount_usd
  FROM procurement.dev_gold.fct_spend
  WHERE status IN ('RECEIVED', 'APPROVED', 'PAID', 'DISPUTED')
),
direct_sums AS (
  SELECT month, category_id, cost_center_id, sum(committed) AS committed,
    sum(invoiced) AS invoiced
  FROM direct
  GROUP BY ALL
),
source_totals AS (
  SELECT month, cost_center_id, sum(committed) AS committed, sum(invoiced) AS invoiced
  FROM direct
  GROUP BY ALL
),
top_totals AS (
  SELECT month, cost_center_id, sum(committed_amount_usd) AS committed,
    sum(invoiced_amount_usd) AS invoiced
  FROM mart
  WHERE category_level = 1 OR category_id IS NULL
  GROUP BY ALL
),
-- What each category should be: its own spend plus the rows of its children.
parts AS (
  SELECT month, category_id, cost_center_id, committed, invoiced
  FROM direct_sums
  WHERE category_id IS NOT NULL
  UNION ALL
  SELECT m.month, m.parent_category_id, m.cost_center_id, m.committed_amount_usd,
    m.invoiced_amount_usd
  FROM mart AS m
  WHERE m.parent_category_id IS NOT NULL AND m.parent_category_id != m.category_id
),
rolled AS (
  SELECT month, category_id, cost_center_id, sum(committed) AS committed,
    sum(invoiced) AS invoiced
  FROM parts
  GROUP BY ALL
),
violations AS (
  SELECT 'top categories and NULL rows differ from the sources' AS rule,
    count(*) AS violations
  FROM source_totals AS s
  FULL OUTER JOIN top_totals AS t
    ON s.month = t.month AND s.cost_center_id <=> t.cost_center_id
  WHERE NOT (s.committed <=> t.committed AND s.invoiced <=> t.invoiced)
  UNION ALL
  SELECT 'category differs from its direct spend plus its children', count(*)
  FROM rolled AS r
  FULL OUTER JOIN (SELECT * FROM mart WHERE category_id IS NOT NULL) AS m
    ON m.month = r.month AND m.category_id = r.category_id
      AND m.cost_center_id <=> r.cost_center_id
  WHERE NOT (r.committed <=> m.committed_amount_usd
    AND r.invoiced <=> m.invoiced_amount_usd)
  UNION ALL
  SELECT 'grain is not unique',
    (SELECT count(*) FROM mart)
      - (SELECT count(*) FROM (SELECT DISTINCT month, category_id, cost_center_id FROM mart))
  UNION ALL
  SELECT 'name, parent or level not the current one', count(*)
  FROM mart AS m
  LEFT JOIN categories AS c ON c.category_id = m.category_id
  WHERE NOT (m.category_name <=> c.category_name
    AND m.parent_category_id <=> c.parent_category_id AND m.category_level <=> c.level)
  UNION ALL
  -- The checks above would pass on an empty table, or without a hierarchy to roll up.
  SELECT 'no rows for one of the three levels', 3 - count(DISTINCT category_level)
  FROM mart
)
SELECT *, CASE WHEN violations = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM violations
ORDER BY rule;

-- 7. Gold columns and types. Expected: 3 rows, all OK.
WITH actual AS (
  SELECT table_name,
    concat_ws(', ', transform(
      sort_array(collect_list(struct(ordinal_position, column_name, full_data_type))),
      c -> concat(c.column_name, ' ', lower(c.full_data_type))
    )) AS columns
  FROM procurement.information_schema.columns
  WHERE table_schema = 'dev_gold'
    AND table_name IN ('fct_spend', 'supplier_payment_performance', 'spend_by_category_month')
  GROUP BY table_name
),
expected AS (
  SELECT * FROM VALUES
    ('fct_spend', 'invoice_id string, po_id string, supplier_id string, invoice_date date, '
      || 'invoice_month date, due_date date, status string, currency_code string, '
      || 'amount decimal(18,2), tax_amount decimal(18,2), supplier_name string, '
      || 'supplier_country_code string, spend_category_id string, '
      || 'payment_terms_code string, supplier_version_start timestamp, '
      || 'payment_terms_due_days int, terms_due_date date, order_date date, '
      || 'cost_center_id string, cost_center_name string, '
      || 'cost_center_version_start timestamp, rate_to_usd decimal(18,8), '
      || 'amount_usd decimal(18,2), tax_amount_usd decimal(18,2)'),
    ('supplier_payment_performance', 'supplier_id string, invoice_month date, '
      || 'supplier_name string, invoice_count bigint, paid_invoice_count bigint, '
      || 'avg_days_to_pay decimal(10,2), paid_on_time_count bigint, '
      || 'paid_on_time_pct decimal(5,2), invoiced_amount_usd decimal(18,2), '
      || 'open_amount_usd decimal(18,2)'),
    ('spend_by_category_month', 'month date, category_id string, category_name string, '
      || 'parent_category_id string, category_level int, cost_center_id string, '
      || 'committed_amount_usd decimal(18,2), invoiced_amount_usd decimal(18,2), '
      || 'amounts_without_rate bigint')
    AS t(table_name, columns)
)
SELECT e.table_name, a.columns,
  CASE WHEN a.columns = e.columns THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
LEFT JOIN actual AS a ON a.table_name = e.table_name
ORDER BY e.table_name;

-- 8. Liquid clustering of fct_spend (fct_spend.sql). Not a query, so it has no `result` column:
--    expected is one row with the value [["invoice_date"],["supplier_id"]]. DESCRIBE DETAIL
--    cannot show it: it rejects a materialized view ("expects a table but ... is a view").
SHOW TBLPROPERTIES procurement.dev_gold.fct_spend ('clusteringColumns');
