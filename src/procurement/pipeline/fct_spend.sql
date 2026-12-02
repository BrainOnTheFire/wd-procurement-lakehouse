-- Gold: fct_spend, one row per invoice, with its dimensions as of the business dates.
--
-- The one gold dataset written in SQL: it shows that one pipeline can mix Python and SQL
-- sources, and it carries the liquid clustering of the project (docs/architecture.md, section 5).
-- The other gold datasets are in gold.py and read this one by its name.
--
-- Point in time: an SCD-2 version is valid from the day it starts up to, not including, the
-- day it ends, by day in the session time zone (UTC, pinned in resources/pipeline.yml). So a
-- change applies to the documents of its own day, and of two versions that start on one day
-- the earlier one is never valid.
--
-- Every join is a left join: an invoice stays even if something it needs is missing, and the
-- expectations report it. They only warn (no ON VIOLATION), as expect_all does in Python.
--
-- The cross join with session_time_zone_guard (a one-row temporary view in gold.py) adds no
-- row and no column. It makes the guard run: Lakeflow evaluates the expectations of a view
-- only when a table reads it, and an update with the wrong time zone fails here.
--
-- The layout of the statement up to the line `AS` is fixed: the local tests read it
-- (tests/unit/pipeline/sql_mv.py).
CREATE MATERIALIZED VIEW ${procurement.gold_schema}.fct_spend (
  CONSTRAINT supplier_version_found EXPECT (supplier_version_start IS NOT NULL),
  CONSTRAINT cost_center_version_found EXPECT (po_id IS NULL OR cost_center_version_start IS NOT NULL),
  CONSTRAINT exchange_rate_found EXPECT (rate_to_usd IS NOT NULL)
)
COMMENT 'One row per invoice, with supplier and cost center as of the business date, in USD.'
CLUSTER BY (invoice_date, supplier_id)
AS
SELECT
  i.invoice_id,
  i.po_id,
  i.supplier_id,
  i.invoice_date,
  trunc(i.invoice_date, 'MM') AS invoice_month,
  i.due_date,
  i.status,
  i.currency_code,
  i.amount,
  i.tax_amount,
  s.supplier_name,
  s.country_code AS supplier_country_code,
  s.spend_category_id,
  s.payment_terms_code,
  s.__START_AT AS supplier_version_start,
  t.due_days AS payment_terms_due_days,
  date_add(i.invoice_date, t.due_days) AS terms_due_date,
  o.order_date,
  o.cost_center_id,
  c.cost_center_name,
  c.__START_AT AS cost_center_version_start,
  r.rate_to_usd,
  -- USD at the rate of the invoice date, rounded half up to cents.
  CAST(round(i.amount * r.rate_to_usd, 2) AS DECIMAL(18,2)) AS amount_usd,
  CAST(round(i.tax_amount * r.rate_to_usd, 2) AS DECIMAL(18,2)) AS tax_amount_usd
FROM ${procurement.silver_schema}.supplier_invoice AS i
-- The supplier version valid on the invoice date.
LEFT JOIN ${procurement.silver_schema}.supplier AS s
  ON s.supplier_id = i.supplier_id
  AND to_date(s.__START_AT) <= i.invoice_date
  AND (s.__END_AT IS NULL OR i.invoice_date < to_date(s.__END_AT))
LEFT JOIN ${procurement.silver_schema}.payment_terms AS t
  ON t.payment_terms_code = s.payment_terms_code
LEFT JOIN ${procurement.silver_schema}.purchase_order AS o
  ON o.po_id = i.po_id
-- The cost center version valid on the order date.
LEFT JOIN ${procurement.silver_schema}.cost_center AS c
  ON c.cost_center_id = o.cost_center_id
  AND to_date(c.__START_AT) <= o.order_date
  AND (c.__END_AT IS NULL OR o.order_date < to_date(c.__END_AT))
-- The whole key of exchange_rate, so at most one rate matches.
LEFT JOIN ${procurement.silver_schema}.exchange_rate AS r
  ON r.rate_date = i.invoice_date AND r.currency_code = i.currency_code
CROSS JOIN session_time_zone_guard
