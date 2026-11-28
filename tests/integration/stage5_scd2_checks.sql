-- Stage 5 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: scale small, seed 42, after day0 + delta 1 (+ delta 2, + delta 3) have gone through
-- the pipeline. Expected values come from the manifests and from the clean tables, so the same
-- statements work after each delta. The counts in the comments are given up to delta 3. Every
-- manifest in the Volume must belong to a run that the pipeline has loaded; query 1 shows
-- whether that is so.

-- 1. Per file of the four dimensions: the manifest's records = bronze = clean + quarantine,
--    and the quarantined rows are as many as the manifest's QUARANTINED entries. All rows of a
--    bad file with the outcome QUARANTINED (`missing_column`) are quarantined; an empty bad
--    file has no rows anywhere.
--    Expected: 7 rows after delta 1, 11 after delta 2, 13 after delta 3, all OK. Only supplier
--    delta files have quarantined rows (3 each, and every row of a bad file).
WITH manifests AS (
  SELECT files, rejections, bad_files
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'files ARRAY<STRUCT<source: STRING, file: STRING, records: INT>>,
      rejections ARRAY<STRUCT<file: STRING, expected_outcome: STRING>>,
      bad_files ARRAY<STRUCT<file: STRING, expected_outcome: STRING, row_count: INT>>'
  )
),
expected AS (
  SELECT entry.source AS source, entry.file AS file, entry.records AS records,
    size(filter(rejections,
      r -> r.file = entry.file AND r.expected_outcome = 'QUARANTINED'))
      + aggregate(
        filter(bad_files, b -> b.file = entry.file AND b.expected_outcome = 'QUARANTINED'),
        0, (total, b) -> total + b.row_count) AS expected_quarantined
  FROM (SELECT explode(files) AS entry, rejections, bad_files FROM manifests)
  WHERE entry.source IN ('location', 'spend_category', 'supplier', 'cost_center')
),
counted AS (
  SELECT 'location' AS source, 'bronze' AS side, _source_file
  FROM procurement.dev_bronze.bronze_location
  UNION ALL
  SELECT 'location', 'clean', _source_file FROM procurement.dev_silver.silver_location_clean
  UNION ALL
  SELECT 'location', 'quarantine', _source_file FROM procurement.dev_silver.quarantine_location
  UNION ALL
  SELECT 'spend_category', 'bronze', _source_file
  FROM procurement.dev_bronze.bronze_spend_category
  UNION ALL
  SELECT 'spend_category', 'clean', _source_file
  FROM procurement.dev_silver.silver_spend_category_clean
  UNION ALL
  SELECT 'spend_category', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_spend_category
  UNION ALL
  SELECT 'supplier', 'bronze', _source_file FROM procurement.dev_bronze.bronze_supplier
  UNION ALL
  SELECT 'supplier', 'clean', _source_file FROM procurement.dev_silver.silver_supplier_clean
  UNION ALL
  SELECT 'supplier', 'quarantine', _source_file FROM procurement.dev_silver.quarantine_supplier
  UNION ALL
  SELECT 'cost_center', 'bronze', _source_file FROM procurement.dev_bronze.bronze_cost_center
  UNION ALL
  SELECT 'cost_center', 'clean', _source_file
  FROM procurement.dev_silver.silver_cost_center_clean
  UNION ALL
  SELECT 'cost_center', 'quarantine', _source_file
  FROM procurement.dev_silver.quarantine_cost_center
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
    WHEN e.records = 0 AND a.file IS NULL THEN 'OK'
    WHEN a.bronze_rows = e.records AND a.bronze_rows = a.clean_rows + a.quarantined_rows
      AND a.quarantined_rows = e.expected_quarantined THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a ON e.source = a.source AND e.file = a.file
ORDER BY source, file;

-- 2. The planted supplier changes (manifest expected_changes).
--    Expected: 3 rows per delta, all OK.
--    Later deltas may change the same supplier again, so no version has to be current still.
--    NEW_VERSION: a version with the new payment terms starts at the new updated_at, and the
--      version that covered the previous updated_at has the old terms and ends by then. (It
--      ends earlier if a later delta filed a stale record just before the change.)
--    NO_NEW_VERSION (only contact_email changed): no version starts at the new updated_at, and
--      the version that covers that time has taken the record: it has the new email, or the
--      values of a still newer record. From delta 2 on, the delta-1 email change of SUP-00019
--      is on a closed version.
--    CURRENT_VERSION_UNCHANGED (stale record): a history version runs from its updated_at to
--      the previous one, and the version that covers the previous updated_at is not replaced:
--      it has the previous values, or those of a still newer record.
WITH manifests AS (
  SELECT run, explode(expected_changes) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'run STRING, expected_changes ARRAY<STRUCT<source: STRING, change_type: STRING,
      expected_effect: STRING, record: MAP<STRING, STRING>,
      previous_record: MAP<STRING, STRING>>>'
  )
),
changes AS (
  SELECT run, entry.record['supplier_id'] AS supplier_id,
    entry.change_type AS change_type, entry.expected_effect AS expected_effect,
    CAST(entry.record['updated_at'] AS TIMESTAMP) AS changed_at,
    CAST(entry.previous_record['updated_at'] AS TIMESTAMP) AS previous_at,
    entry.record['payment_terms_code'] AS new_terms,
    entry.previous_record['payment_terms_code'] AS old_terms,
    entry.record['contact_email'] AS new_email,
    entry.record['status'] AS record_status,
    -- The tracked columns and the email of the version that was current before the record.
    concat_ws('|', entry.previous_record['supplier_name'],
      entry.previous_record['country_code'], entry.previous_record['city'],
      entry.previous_record['address_line1'], entry.previous_record['spend_category_id'],
      entry.previous_record['payment_terms_code'],
      entry.previous_record['default_currency_code'], entry.previous_record['status'],
      entry.previous_record['contact_email']) AS previous_values
  FROM manifests
  WHERE entry.source = 'supplier'
),
versions AS (
  SELECT *,
    concat_ws('|', supplier_name, country_code, city, address_line1, spend_category_id,
      payment_terms_code, default_currency_code, status, contact_email) AS current_values
  FROM procurement.dev_silver.supplier
),
measured AS (
  SELECT c.run, c.supplier_id, c.change_type, c.expected_effect, c.changed_at, c.previous_at,
    count(v.supplier_id) AS versions,
    count_if(v.__START_AT = c.changed_at) AS starting_at_change,
    count_if(v.__START_AT = c.changed_at AND v.payment_terms_code = c.new_terms)
      AS new_version,
    count_if(v.__START_AT <= c.previous_at AND c.previous_at < v.__END_AT
      AND v.__END_AT <= c.changed_at AND v.payment_terms_code = c.old_terms) AS old_closed,
    count_if(v.__START_AT < c.changed_at
      AND (v.__END_AT IS NULL OR c.changed_at < v.__END_AT)
      AND (v.updated_at > c.changed_at
        OR (v.updated_at = c.changed_at AND v.contact_email = c.new_email)))
      AS covering_applied,
    count_if(v.__START_AT = c.changed_at AND v.__END_AT = c.previous_at
      AND v.status = c.record_status) AS stale_in_history,
    count_if(v.__START_AT <= c.previous_at
      AND (v.__END_AT IS NULL OR c.previous_at < v.__END_AT)
      AND (v.updated_at > c.previous_at
        OR (v.updated_at = c.previous_at AND v.current_values = c.previous_values)))
      AS previous_kept
  FROM changes AS c
  LEFT JOIN versions AS v ON v.supplier_id = c.supplier_id
  GROUP BY ALL
)
SELECT *,
  CASE
    WHEN expected_effect = 'NEW_VERSION' AND new_version = 1 AND old_closed = 1 THEN 'OK'
    WHEN expected_effect = 'NO_NEW_VERSION' AND starting_at_change = 0
      AND covering_applied = 1 THEN 'OK'
    WHEN expected_effect = 'CURRENT_VERSION_UNCHANGED' AND stale_in_history = 1
      AND previous_kept = 1 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM measured
ORDER BY run, change_type;

-- 3. Versions per key. Rows are listed for every key that has, or should have, more than one
--    version, and for every key whose count is wrong.
--    Expected number of versions:
--      supplier: 1 + the distinct updated_at of the manifest changes of the key that add a
--        version (NEW_VERSION and CURRENT_VERSION_UNCHANGED). An email-only change adds none.
--        A later delta can send the same stale record again: it adds nothing.
--      the others: the distinct updated_at values of the key in silver_<source>_clean. Every
--        change the generator makes to them touches a tracked column.
--    Expected: all OK. supplier lists 2 keys after delta 1, 4 after delta 2 and 6 after
--    delta 3.
WITH manifests AS (
  SELECT explode(expected_changes) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'expected_changes ARRAY<STRUCT<source: STRING, expected_effect: STRING,
      record: MAP<STRING, STRING>>>'
  )
),
added AS (
  SELECT entry.record['supplier_id'] AS key,
    count(DISTINCT CASE
      WHEN entry.expected_effect IN ('NEW_VERSION', 'CURRENT_VERSION_UNCHANGED')
      THEN entry.record['updated_at'] END) AS added_versions
  FROM manifests
  WHERE entry.source = 'supplier'
  GROUP BY ALL
),
expected AS (
  SELECT 'supplier' AS source, k.key, 1 + coalesce(a.added_versions, 0) AS expected_versions
  FROM (
    SELECT DISTINCT supplier_id AS key FROM procurement.dev_silver.silver_supplier_clean
  ) AS k
  LEFT JOIN added AS a ON a.key = k.key
  UNION ALL
  SELECT 'location', location_id, count(DISTINCT updated_at)
  FROM procurement.dev_silver.silver_location_clean
  GROUP BY location_id
  UNION ALL
  SELECT 'spend_category', category_id, count(DISTINCT updated_at)
  FROM procurement.dev_silver.silver_spend_category_clean
  GROUP BY category_id
  UNION ALL
  SELECT 'cost_center', cost_center_id, count(DISTINCT updated_at)
  FROM procurement.dev_silver.silver_cost_center_clean
  GROUP BY cost_center_id
),
actual AS (
  SELECT 'supplier' AS source, supplier_id AS key, count(*) AS silver_versions
  FROM procurement.dev_silver.supplier
  GROUP BY supplier_id
  UNION ALL
  SELECT 'location', location_id, count(*)
  FROM procurement.dev_silver.location
  GROUP BY location_id
  UNION ALL
  SELECT 'spend_category', category_id, count(*)
  FROM procurement.dev_silver.spend_category
  GROUP BY category_id
  UNION ALL
  SELECT 'cost_center', cost_center_id, count(*)
  FROM procurement.dev_silver.cost_center
  GROUP BY cost_center_id
)
SELECT coalesce(e.source, a.source) AS source, coalesce(e.key, a.key) AS key,
  e.expected_versions, a.silver_versions,
  CASE WHEN a.silver_versions <=> e.expected_versions THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
FULL OUTER JOIN actual AS a ON e.source = a.source AND e.key = a.key
WHERE NOT (a.silver_versions <=> e.expected_versions) OR e.expected_versions > 1
ORDER BY source, key;

-- 4. History integrity and totals. Per dimension: one current row per key; each version ends
--    where the next one starts (no gap, no overlap) and the last one is open; neighbouring
--    versions differ in a tracked column.
--    Expected: 4 rows, all OK. silver_rows / current_rows:
--                      after delta 1   after delta 2   after delta 3
--      cost_center       11 / 10         12 / 10         13 / 10
--      location           5 / 5           6 / 5           6 / 5
--      spend_category    13 / 12         14 / 12         14 / 12
--      supplier          33 / 31         36 / 32         39 / 33
WITH versions AS (
  SELECT 'location' AS source, location_id AS key, __START_AT AS start_at, __END_AT AS end_at,
    to_json(struct(location_name, country_code, city, region, address_line1, postal_code,
      is_active)) AS tracked
  FROM procurement.dev_silver.location
  UNION ALL
  SELECT 'spend_category', category_id, __START_AT, __END_AT,
    to_json(struct(category_name, parent_category_id, is_active))
  FROM procurement.dev_silver.spend_category
  UNION ALL
  SELECT 'supplier', supplier_id, __START_AT, __END_AT,
    to_json(struct(supplier_name, country_code, city, address_line1, spend_category_id,
      payment_terms_code, default_currency_code, status))
  FROM procurement.dev_silver.supplier
  UNION ALL
  SELECT 'cost_center', cost_center_id, __START_AT, __END_AT,
    to_json(struct(cost_center_name, parent_cost_center_id, owner_name, location_id,
      is_active))
  FROM procurement.dev_silver.cost_center
),
ordered AS (
  SELECT *,
    lead(start_at) OVER (PARTITION BY source, key ORDER BY start_at) AS next_start_at,
    lead(tracked) OVER (PARTITION BY source, key ORDER BY start_at) AS next_tracked
  FROM versions
),
measured AS (
  SELECT source, count(*) AS silver_rows, count(DISTINCT key) AS keys,
    count_if(end_at IS NULL) AS current_rows,
    count(DISTINCT CASE WHEN end_at IS NULL THEN key END) AS keys_with_current,
    count_if(NOT (end_at <=> next_start_at)) AS gaps_or_overlaps,
    count_if(start_at IS NULL OR coalesce(start_at >= end_at, false)) AS bad_intervals,
    count_if(coalesce(tracked = next_tracked, false)) AS unchanged_neighbours
  FROM ordered
  GROUP BY source
)
SELECT e.source, m.silver_rows, m.keys, m.current_rows, m.gaps_or_overlaps, m.bad_intervals,
  m.unchanged_neighbours,
  CASE
    WHEN m.current_rows = m.keys AND m.keys_with_current = m.keys AND m.gaps_or_overlaps = 0
      AND m.bad_intervals = 0 AND m.unchanged_neighbours = 0 THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM VALUES ('location'), ('spend_category'), ('supplier'), ('cost_center') AS e(source)
LEFT JOIN measured AS m ON m.source = e.source
ORDER BY e.source;

-- 5. quarantine_supplier against the QUARANTINED entries of the delta manifests, matched on
--    file and values as received. Expected: 3 rows per delta (NULL_KEY, BAD_TYPE, BAD_ENUM),
--    all OK. A row that is only on one side shows as MISSING or UNEXPECTED.
--    The rows of bad files have no entry of their own and are left out here: query 1 counts
--    them. The other three quarantine tables must be empty; query 1 checks that.
WITH bad AS (
  SELECT entry.file AS file
  FROM (
    SELECT explode(bad_files) AS entry
    FROM read_files(
      '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
      format => 'json',
      multiLine => true,
      schema => 'bad_files ARRAY<STRUCT<file: STRING>>'
    )
  )
),
manifests AS (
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
    entry.record['supplier_id'] AS supplier_id,
    entry.record['status'] AS status,
    entry.record['contact_email'] AS contact_email,
    entry.record['updated_at'] AS updated_at
  FROM manifests
  WHERE entry.source = 'supplier' AND entry.expected_outcome = 'QUARANTINED'
),
actual AS (
  SELECT regexp_extract(_source_file, '[^/]+/[^/]+$', 0) AS file, reason_code, reason_detail,
    supplier_id, status, contact_email, updated_at
  FROM procurement.dev_silver.quarantine_supplier
  WHERE regexp_extract(_source_file, '[^/]+/[^/]+$', 0) NOT IN (SELECT file FROM bad)
)
SELECT coalesce(e.file, a.file) AS file, e.record_number,
  coalesce(e.supplier_id, a.supplier_id) AS supplier_id,
  coalesce(e.status, a.status) AS status,
  coalesce(e.updated_at, a.updated_at) AS updated_at,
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
    AND e.supplier_id <=> a.supplier_id
    AND e.status <=> a.status
    AND e.contact_email <=> a.contact_email
    AND e.updated_at <=> a.updated_at
ORDER BY file, e.record_number;

-- 6. DEDUPED supplier entries: both copies pass the checks, silver has one version for them,
--    none is quarantined. Expected: 1 row per delta with 2 / 1 / 0, all OK.
WITH manifests AS (
  SELECT explode(rejections) AS entry
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/delta_*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'rejections ARRAY<STRUCT<source: STRING, file: STRING,
      expected_outcome: STRING, record: MAP<STRING, STRING>>>'
  )
),
duplicates AS (
  SELECT entry.file AS file, entry.record['supplier_id'] AS supplier_id,
    CAST(entry.record['updated_at'] AS TIMESTAMP) AS updated_at
  FROM manifests
  WHERE entry.source = 'supplier' AND entry.expected_outcome = 'DEDUPED'
),
counted AS (
  SELECT d.file, d.supplier_id,
    (SELECT count(*) FROM procurement.dev_silver.silver_supplier_clean AS c
      WHERE c.supplier_id = d.supplier_id AND c.updated_at = d.updated_at) AS in_clean,
    (SELECT count(*) FROM procurement.dev_silver.supplier AS s
      WHERE s.supplier_id = d.supplier_id AND s.__START_AT = d.updated_at) AS in_silver,
    (SELECT count(*) FROM procurement.dev_silver.quarantine_supplier AS q
      WHERE q.supplier_id = d.supplier_id) AS in_quarantine
  FROM duplicates AS d
)
SELECT *,
  CASE WHEN in_clean = 2 AND in_silver = 1 AND in_quarantine = 0 THEN 'OK' ELSE 'CHECK' END
    AS result
FROM counted
ORDER BY file;

-- 7. Silver dimensions are typed, flattened, have the SCD-2 columns and no helper columns.
--    Expected: 4 rows, all OK.
WITH actual AS (
  SELECT table_name,
    concat_ws(', ', transform(
      sort_array(collect_list(struct(ordinal_position, column_name, data_type))),
      c -> concat(c.column_name, ' ', c.data_type)
    )) AS columns
  FROM procurement.information_schema.columns
  WHERE table_schema = 'dev_silver'
    AND table_name IN ('location', 'spend_category', 'supplier', 'cost_center')
  GROUP BY table_name
),
expected AS (
  SELECT * FROM VALUES
    ('location', 'location_id STRING, location_name STRING, country_code STRING, '
      || 'city STRING, region STRING, address_line1 STRING, postal_code STRING, '
      || 'is_active BOOLEAN, updated_at TIMESTAMP, _source_file STRING, '
      || '_ingested_at TIMESTAMP, __START_AT TIMESTAMP, __END_AT TIMESTAMP'),
    ('spend_category', 'category_id STRING, category_name STRING, '
      || 'parent_category_id STRING, level INT, is_active BOOLEAN, updated_at TIMESTAMP, '
      || '_source_file STRING, _ingested_at TIMESTAMP, __START_AT TIMESTAMP, '
      || '__END_AT TIMESTAMP'),
    ('supplier', 'supplier_id STRING, supplier_name STRING, tax_id STRING, '
      || 'country_code STRING, city STRING, address_line1 STRING, '
      || 'spend_category_id STRING, payment_terms_code STRING, '
      || 'default_currency_code STRING, status STRING, contact_email STRING, '
      || 'updated_at TIMESTAMP, _source_file STRING, _ingested_at TIMESTAMP, '
      || '__START_AT TIMESTAMP, __END_AT TIMESTAMP'),
    ('cost_center', 'cost_center_id STRING, cost_center_name STRING, '
      || 'parent_cost_center_id STRING, owner_name STRING, owner_email STRING, '
      || 'location_id STRING, is_active BOOLEAN, updated_at TIMESTAMP, '
      || '_source_file STRING, _ingested_at TIMESTAMP, __START_AT TIMESTAMP, '
      || '__END_AT TIMESTAMP')
    AS t(table_name, columns)
)
SELECT e.table_name, a.columns,
  CASE WHEN a.columns = e.columns THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
LEFT JOIN actual AS a ON a.table_name = e.table_name
ORDER BY e.table_name;
