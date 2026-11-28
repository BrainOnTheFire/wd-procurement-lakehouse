-- Stage 4 checks for the dev target. Run in the Databricks SQL editor, one statement at a time,
-- after day0 and delta 1 (and any later deltas; scale small, seed 42) have gone through the
-- pipeline. Every manifest in the Volume must belong to a run that the pipeline has loaded.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.

-- 1. quarantine_exchange_rate against the QUARANTINED entries of the delta manifests, matched
--    on file and values as received. Expected: 3 rows per delta (NULL_KEY, BAD_TYPE,
--    OUT_OF_RANGE), all OK. A row that is only on one side shows as MISSING or UNEXPECTED.
WITH manifest AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING, record_number: INT,
      reason_code: STRING, expected_outcome: STRING, record: MAP<STRING, STRING>>>'
  )
),
expected AS (
  SELECT entry.file AS file, entry.record_number AS record_number,
    entry.reason_code AS reason_code,
    entry.record['rate_date'] AS rate_date,
    entry.record['currency_code'] AS currency_code,
    try_cast(entry.record['rate_to_usd'] AS DECIMAL(18,8)) AS rate_to_usd
  FROM manifest
  WHERE entry.source = 'exchange_rate' AND entry.expected_outcome = 'QUARANTINED'
),
actual AS (
  SELECT regexp_extract(_source_file, '[^/]+/[^/]+$', 0) AS file, reason_code, reason_detail,
    rate_date, currency_code, try_cast(rate_to_usd AS DECIMAL(18,8)) AS rate_to_usd
  FROM procurement.dev_silver.quarantine_exchange_rate
)
SELECT e.record_number,
  coalesce(e.rate_date, a.rate_date) AS rate_date,
  coalesce(e.currency_code, a.currency_code) AS currency_code,
  coalesce(e.rate_to_usd, a.rate_to_usd) AS rate_to_usd,
  e.reason_code AS expected_reason, a.reason_code AS actual_reason, a.reason_detail,
  CASE
    WHEN a.file IS NULL THEN 'MISSING'
    WHEN e.file IS NULL THEN 'UNEXPECTED'
    WHEN a.reason_code = e.reason_code THEN 'OK'
    ELSE 'WRONG_REASON'
  END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a
  ON e.file = a.file
    AND e.rate_date <=> a.rate_date
    AND e.currency_code <=> a.currency_code
    AND e.rate_to_usd <=> a.rate_to_usd
ORDER BY coalesce(e.file, a.file), e.record_number;

-- 2. DEDUPED entries: both copies pass the checks, silver keeps one, none is quarantined.
--    Expected: 1 row with 2 / 1 / 0, OK.
WITH manifest AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_0001/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING,
      expected_outcome: STRING, record: MAP<STRING, STRING>>>'
  )
),
duplicates AS (
  SELECT entry.file AS file,
    CAST(entry.record['rate_date'] AS DATE) AS rate_date,
    entry.record['currency_code'] AS currency_code
  FROM manifest
  WHERE entry.source = 'exchange_rate' AND entry.expected_outcome = 'DEDUPED'
),
counted AS (
  SELECT d.rate_date, d.currency_code,
    (SELECT count(*) FROM procurement.dev_silver.silver_exchange_rate_clean AS c
      WHERE c.rate_date = d.rate_date AND c.currency_code = d.currency_code
        AND regexp_extract(c._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_clean,
    (SELECT count(*) FROM procurement.dev_silver.exchange_rate AS s
      WHERE s.rate_date = d.rate_date AND s.currency_code = d.currency_code) AS in_silver,
    (SELECT count(*) FROM procurement.dev_silver.quarantine_exchange_rate AS q
      WHERE try_cast(q.rate_date AS DATE) = d.rate_date AND q.currency_code = d.currency_code
        AND regexp_extract(q._source_file, '[^/]+/[^/]+$', 0) = d.file) AS in_quarantine
  FROM duplicates AS d
)
SELECT *,
  CASE WHEN in_clean = 2 AND in_silver = 1 AND in_quarantine = 0 THEN 'OK' ELSE 'CHECK' END
    AS result
FROM counted;

-- 3. Per file of the three sources: bronze = clean + quarantine.
--    Expected: all OK: day0 of currency (12), payment_terms (6) and exchange_rate
--    (4380 = 4380 + 0), and 1 row per delta of exchange_rate (16 = 13 + 3).
WITH counted AS (
  SELECT 'currency' AS source, 'bronze' AS side, _source_file
  FROM procurement.dev_bronze.bronze_currency
  UNION ALL
  SELECT 'currency', 'clean', _source_file FROM procurement.dev_silver.silver_currency_clean
  UNION ALL
  SELECT 'currency', 'quarantine', _source_file FROM procurement.dev_silver.quarantine_currency
  UNION ALL
  SELECT 'payment_terms', 'bronze', _source_file
  FROM procurement.dev_bronze.bronze_payment_terms
  UNION ALL
  SELECT 'payment_terms', 'clean', _source_file
  FROM procurement.dev_silver.silver_payment_terms_clean
  UNION ALL
  SELECT 'payment_terms', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_payment_terms
  UNION ALL
  SELECT 'exchange_rate', 'bronze', _source_file
  FROM procurement.dev_bronze.bronze_exchange_rate
  UNION ALL
  SELECT 'exchange_rate', 'clean', _source_file
  FROM procurement.dev_silver.silver_exchange_rate_clean
  UNION ALL
  SELECT 'exchange_rate', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_exchange_rate
),
per_file AS (
  SELECT source, regexp_extract(_source_file, '[^/]+$', 0) AS file,
    count_if(side = 'bronze') AS bronze_rows,
    count_if(side = 'clean') AS clean_rows,
    count_if(side = 'quarantine') AS quarantined_rows
  FROM counted
  GROUP BY source, _source_file
)
SELECT *,
  CASE WHEN bronze_rows = clean_rows + quarantined_rows THEN 'OK' ELSE 'CHECK' END AS result
FROM per_file
ORDER BY source, file;

-- 4. The silver tables hold one row per key, and day0 has nothing to quarantine.
--    For exchange_rate the expected counts come from all manifests: the records of its files
--    less every rejection is the number of keys, and quarantine has the QUARANTINED ones.
--    Expected: 3 rows, all OK: 12, 6, and 4380 of day0 + 12 per delta.
WITH exchange_rate_files AS (
  SELECT entry.records AS records,
    size(filter(rejections, r -> r.file = entry.file)) AS rejected,
    size(filter(rejections,
      r -> r.file = entry.file AND r.expected_outcome = 'QUARANTINED')) AS quarantined
  FROM (
    SELECT explode(files) AS entry, rejections
    FROM read_files(
      '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
      format => 'json',
      multiLine => true,
      schema => 'files ARRAY<STRUCT<source: STRING, file: STRING, records: INT>>,
        rejections ARRAY<STRUCT<file: STRING, expected_outcome: STRING>>'
    )
  )
  WHERE entry.source = 'exchange_rate'
),
actual AS (
  SELECT 'currency' AS source, count(*) AS silver_rows,
    count(DISTINCT currency_code) AS distinct_keys,
    (SELECT count(*) FROM procurement.dev_silver.quarantine_currency) AS quarantined_rows
  FROM procurement.dev_silver.currency
  UNION ALL
  SELECT 'payment_terms', count(*), count(DISTINCT payment_terms_code),
    (SELECT count(*) FROM procurement.dev_silver.quarantine_payment_terms)
  FROM procurement.dev_silver.payment_terms
  UNION ALL
  SELECT 'exchange_rate', count(*), count(DISTINCT rate_date, currency_code),
    (SELECT count(*) FROM procurement.dev_silver.quarantine_exchange_rate)
  FROM procurement.dev_silver.exchange_rate
),
expected AS (
  SELECT * FROM VALUES ('currency', 12, 0), ('payment_terms', 6, 0)
    AS t(source, expected_rows, expected_quarantined)
  UNION ALL
  SELECT 'exchange_rate', sum(records - rejected), sum(quarantined)
  FROM exchange_rate_files
)
SELECT source, e.expected_rows, a.silver_rows, a.distinct_keys, a.quarantined_rows,
  CASE
    WHEN a.silver_rows = e.expected_rows AND a.distinct_keys = e.expected_rows
      AND a.quarantined_rows = e.expected_quarantined THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (source)
ORDER BY source;

-- 5. Silver tables are typed and have no helper columns. Expected: 3 rows, all OK.
WITH actual AS (
  SELECT table_name,
    concat_ws(', ', transform(
      sort_array(collect_list(struct(ordinal_position, column_name, data_type))),
      c -> concat(c.column_name, ' ', c.data_type)
    )) AS columns
  FROM procurement.information_schema.columns
  WHERE table_schema = 'dev_silver'
    AND table_name IN ('currency', 'payment_terms', 'exchange_rate')
  GROUP BY table_name
),
expected AS (
  SELECT * FROM VALUES
    ('currency', 'currency_code STRING, currency_name STRING, minor_units INT, '
      || 'is_active BOOLEAN, _source_file STRING, _ingested_at TIMESTAMP'),
    ('payment_terms', 'payment_terms_code STRING, description STRING, due_days INT, '
      || 'discount_pct DECIMAL, discount_days INT, _source_file STRING, '
      || '_ingested_at TIMESTAMP'),
    ('exchange_rate', 'rate_date DATE, currency_code STRING, rate_to_usd DECIMAL, '
      || '_source_file STRING, _ingested_at TIMESTAMP')
    AS t(table_name, columns)
)
SELECT table_name, a.columns,
  CASE WHEN a.columns = e.columns THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
LEFT JOIN actual AS a USING (table_name)
ORDER BY table_name;
