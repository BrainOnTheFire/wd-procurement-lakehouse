"""The queries and expectations of the gold marts (docs/data_model.md section 6).

Pure Python, so a local Spark session can run the same SQL as the pipeline.
"""

# The time zone the queries are written for: it decides on which day a version starts.
# resources/pipeline.yml and the local tests set it.
SESSION_TIME_ZONE = "UTC"

# The guard: an update must fail if the setting above is not applied. The name is compared, so
# the serverless default `Etc/UTC` fails too: same clock, but the setting did not arrive.
TIME_ZONE_GUARD_VIEW = "session_time_zone_guard"
TIME_ZONE_GUARD_QUERY = "SELECT current_timezone() AS tz"
TIME_ZONE_EXPECTATION = "session_time_zone_is_utc"
TIME_ZONE_CONDITION = f"tz = '{SESSION_TIME_ZONE}'"

# One row per payment with its invoice. The payment mart reads it, and it carries the payment
# expectations: an expectation can only use columns of its own dataset.
PAYMENT_CHECKS_VIEW = "invoice_payment_checks"

# Warn only: a row that breaks one stays in its dataset. No predicate can be NULL.
FCT_SPEND_EXPECTATIONS = {
    "supplier_version_found": "supplier_version_start IS NOT NULL",
    "cost_center_version_found": "po_id IS NULL OR cost_center_version_start IS NOT NULL",
    "exchange_rate_found": "rate_to_usd IS NOT NULL",
}
PAYMENT_EXPECTATIONS = {
    "paid_on_or_after_invoice_date": "payment_date >= invoice_date",
    "same_currency_as_invoice": "currency_code = invoice_currency_code",
}
SPEND_BY_CATEGORY_EXPECTATIONS = {"every_amount_has_a_rate": "amounts_without_rate = 0"}

# Orders that commit no money, and invoices that are not owed.
UNCOMMITTED_ORDER_STATUSES = ("DRAFT", "CANCELLED")
VOID_INVOICE_STATUS = "VOID"


def _as_of(version: str, day: str) -> str:
    """True for the one SCD-2 version of `version` that is valid on `day`, a DATE.

    The comparison is by day, in the session time zone (UTC in the pipeline): a version is
    valid from the day it starts up to, not including, the day it ends. So a change applies
    to the documents of its own day, and of two versions that start on one day the earlier
    one is never valid.
    """
    return (
        f"to_date({version}.__START_AT) <= {day} "
        f"AND ({version}.__END_AT IS NULL OR {day} < to_date({version}.__END_AT))"
    )


def _usd(amount: str) -> str:
    """`amount` converted with the rate joined as `r`, rounded half up to cents."""
    return f"CAST(round({amount} * r.rate_to_usd, 2) AS DECIMAL(18,2))"


def _rate_join(document: str, day: str) -> str:
    """Join on the whole key of `exchange_rate`, so at most one rate matches."""
    return f"r.rate_date = {day} AND r.currency_code = {document}.currency_code"


def fct_spend_query(silver: str) -> str:
    """One row per invoice, with its dimensions as of the business dates.

    Every join is a left join: an invoice stays even if something it needs is missing, and
    the expectations report it.
    """
    return f"""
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
  {_usd("i.amount")} AS amount_usd,
  {_usd("i.tax_amount")} AS tax_amount_usd
FROM {silver}.supplier_invoice AS i
LEFT JOIN {silver}.supplier AS s
  ON s.supplier_id = i.supplier_id AND {_as_of("s", "i.invoice_date")}
LEFT JOIN {silver}.payment_terms AS t
  ON t.payment_terms_code = s.payment_terms_code
LEFT JOIN {silver}.purchase_order AS o
  ON o.po_id = i.po_id
LEFT JOIN {silver}.cost_center AS c
  ON c.cost_center_id = o.cost_center_id AND {_as_of("c", "o.order_date")}
LEFT JOIN {silver}.exchange_rate AS r
  ON {_rate_join("i", "i.invoice_date")}
"""


def invoice_payment_checks_query(silver: str) -> str:
    """Every payment of silver, with what its expectations compare it with.

    The join drops no payment: silver only accepts a payment whose invoice it has.
    """
    return f"""
SELECT
  p.payment_id,
  p.invoice_id,
  p.payment_date,
  p.amount,
  p.currency_code,
  i.invoice_date,
  i.currency_code AS invoice_currency_code
FROM {silver}.invoice_payment AS p
JOIN {silver}.supplier_invoice AS i
  ON i.invoice_id = p.invoice_id
"""


def supplier_payment_performance_query(silver: str, gold: str) -> str:
    """One row per supplier and month of the invoice date, without VOID invoices.

    An invoice is paid when its payments cover amount plus tax, whatever its status says,
    and on time when its last payment is not after `terms_due_date`. Nothing depends on the
    day of the refresh. A payment in another currency cannot be added up, so it is left out.
    """
    return f"""
WITH payments AS (
  SELECT invoice_id, sum(amount) AS paid_amount, max(payment_date) AS last_payment_date
  FROM {PAYMENT_CHECKS_VIEW}
  WHERE currency_code = invoice_currency_code
  GROUP BY invoice_id
),
invoices AS (
  SELECT
    f.supplier_id,
    f.invoice_month,
    f.invoice_date,
    f.terms_due_date,
    f.rate_to_usd,
    f.amount_usd + f.tax_amount_usd AS total_usd,
    f.amount + f.tax_amount - coalesce(p.paid_amount, 0) AS open_amount,
    coalesce(p.paid_amount >= f.amount + f.tax_amount, false) AS is_paid,
    p.last_payment_date
  FROM {gold}.fct_spend AS f
  LEFT JOIN payments AS p
    ON p.invoice_id = f.invoice_id
  WHERE f.status != '{VOID_INVOICE_STATUS}'
),
monthly AS (
  SELECT
    supplier_id,
    invoice_month,
    count(*) AS invoice_count,
    count_if(is_paid) AS paid_invoice_count,
    avg(CASE WHEN is_paid THEN datediff(last_payment_date, invoice_date) END) AS days_to_pay,
    count_if(is_paid AND coalesce(last_payment_date <= terms_due_date, false))
      AS paid_on_time_count,
    sum(total_usd) AS invoiced_amount_usd,
    -- An overpaid invoice has nothing open; its surplus reduces no other invoice.
    sum(CAST(round(greatest(open_amount, 0) * rate_to_usd, 2) AS DECIMAL(18,2)))
      AS open_amount_usd
  FROM invoices
  GROUP BY supplier_id, invoice_month
)
SELECT
  m.supplier_id,
  m.invoice_month,
  s.supplier_name,
  m.invoice_count,
  m.paid_invoice_count,
  CAST(m.days_to_pay AS DECIMAL(10,2)) AS avg_days_to_pay,
  m.paid_on_time_count,
  CAST(round(100.0 * m.paid_on_time_count / nullif(m.paid_invoice_count, 0), 2)
    AS DECIMAL(5,2)) AS paid_on_time_pct,
  CAST(m.invoiced_amount_usd AS DECIMAL(18,2)) AS invoiced_amount_usd,
  CAST(m.open_amount_usd AS DECIMAL(18,2)) AS open_amount_usd
FROM monthly AS m
LEFT JOIN {silver}.supplier AS s
  ON s.supplier_id = m.supplier_id AND s.__END_AT IS NULL
"""


def spend_by_category_month_query(silver: str, gold: str) -> str:
    """Committed and invoiced spend per month, category and cost center, net of tax.

    A category includes everything below it, so only rows of one level can be added up. The
    hierarchy has three levels (a rule of silver), which two self-joins cover. It is the
    current one: a category that was renamed or moved reports its whole history there.
    Spend whose category is unknown stays in a row with a NULL category.
    """
    uncommitted = ", ".join(f"'{status}'" for status in UNCOMMITTED_ORDER_STATUSES)
    return f"""
WITH categories AS (
  SELECT category_id, category_name, parent_category_id, level
  FROM {silver}.spend_category
  WHERE __END_AT IS NULL
),
-- Each category with itself and every category above it.
roll_up AS (
  SELECT
    c.category_id,
    explode(array_compact(array_distinct(
      array(c.category_id, p.category_id, g.category_id)))) AS counted_in
  FROM categories AS c
  LEFT JOIN categories AS p
    ON p.category_id = c.parent_category_id
  LEFT JOIN categories AS g
    ON g.category_id = p.parent_category_id
),
spend AS (
  -- Committed: order lines, with their own category, as of the order date.
  SELECT
    trunc(o.order_date, 'MM') AS month,
    l.spend_category_id AS category_id,
    o.cost_center_id,
    {_usd("l.line_amount")} AS committed_usd,
    CAST(NULL AS DECIMAL(18,2)) AS invoiced_usd,
    r.rate_to_usd
  FROM {silver}.purchase_order_line AS l
  JOIN {silver}.purchase_order AS o
    ON o.po_id = l.po_id
  LEFT JOIN {silver}.exchange_rate AS r
    ON {_rate_join("o", "o.order_date")}
  WHERE o.status NOT IN ({uncommitted})
  UNION ALL
  -- Invoiced: invoices, with the category their supplier had on the invoice date.
  SELECT
    invoice_month,
    spend_category_id,
    cost_center_id,
    CAST(NULL AS DECIMAL(18,2)),
    amount_usd,
    rate_to_usd
  FROM {gold}.fct_spend
  WHERE status != '{VOID_INVOICE_STATUS}'
),
rolled AS (
  SELECT
    s.month,
    u.counted_in AS category_id,
    s.cost_center_id,
    sum(s.committed_usd) AS committed_usd,
    sum(s.invoiced_usd) AS invoiced_usd,
    count_if(s.rate_to_usd IS NULL) AS amounts_without_rate
  FROM spend AS s
  LEFT JOIN roll_up AS u
    ON u.category_id = s.category_id
  GROUP BY s.month, u.counted_in, s.cost_center_id
)
SELECT
  a.month,
  a.category_id,
  c.category_name,
  c.parent_category_id,
  c.level AS category_level,
  a.cost_center_id,
  CAST(coalesce(a.committed_usd, 0) AS DECIMAL(18,2)) AS committed_amount_usd,
  CAST(coalesce(a.invoiced_usd, 0) AS DECIMAL(18,2)) AS invoiced_amount_usd,
  a.amounts_without_rate
FROM rolled AS a
LEFT JOIN categories AS c
  ON c.category_id = a.category_id
"""
