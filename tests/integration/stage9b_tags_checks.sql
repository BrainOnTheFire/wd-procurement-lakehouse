-- Tags checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_` (prod has no prefix).
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: after the `setup` job and one run of procurement_ingest (its apply_tags task). The
-- expected values below are those of conf/sources.yml (pii_columns) and of the layers; a change
-- there changes them here. Plain tags: they are metadata and mask nothing.

-- 1. Every project schema has layer = its name without the prefix, and domain = procurement.
--    Expected: 4 rows, all OK.
WITH expected AS (
  SELECT * FROM VALUES
    ('dev_bronze', 'bronze'), ('dev_silver', 'silver'), ('dev_gold', 'gold'), ('dev_ops', 'ops')
    AS t(schema_name, layer)
),
actual AS (
  SELECT schema_name,
    max(CASE WHEN tag_name = 'layer' THEN tag_value END) AS layer,
    max(CASE WHEN tag_name = 'domain' THEN tag_value END) AS domain
  FROM procurement.information_schema.schema_tags
  WHERE tag_name IN ('layer', 'domain')
  GROUP BY schema_name
)
SELECT e.schema_name, a.layer, a.domain,
  CASE WHEN a.layer = e.layer AND a.domain = 'procurement' THEN 'OK' ELSE 'CHECK' END AS result
FROM expected AS e
LEFT JOIN actual AS a ON a.schema_name = e.schema_name
ORDER BY e.schema_name;

-- 2. Every streaming table and materialized view of the four schemas has layer = its schema
--    without the prefix, and the internal __materialization_* tables have no tag.
--    Expected: 2 rows, all OK.
WITH pipeline_tables AS (
  SELECT table_schema, table_name
  FROM procurement.information_schema.tables
  WHERE table_schema IN ('dev_bronze', 'dev_silver', 'dev_gold', 'dev_ops')
    AND table_type IN ('STREAMING_TABLE', 'MATERIALIZED_VIEW')
),
layers AS (
  SELECT schema_name, table_name, tag_value
  FROM procurement.information_schema.table_tags
  WHERE tag_name = 'layer'
)
SELECT 'a pipeline table without its layer' AS rule, count(*) AS violations,
  CASE WHEN count(*) = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM pipeline_tables AS t
LEFT JOIN layers AS l ON l.schema_name = t.table_schema AND l.table_name = t.table_name
WHERE l.tag_value IS NULL OR l.tag_value != substr(t.table_schema, length('dev_') + 1)
UNION ALL
SELECT 'an internal table with a layer', count(*),
  CASE WHEN count(*) = 0 THEN 'OK' ELSE 'CHECK' END
FROM layers
WHERE schema_name LIKE 'dev\_%' AND table_name LIKE '\_\_%';

-- 3. The pii tag is on exactly the columns of pii_columns in conf/sources.yml: in the final table
--    of the source, in silver_<source>_clean and in quarantine_<source>, with the configured
--    kind, and nowhere else. Expected: 2 rows, all OK.
WITH configured AS (
  SELECT * FROM VALUES
    ('supplier', 'contact_email', 'email'),
    ('supplier', 'tax_id', 'tax_id'),
    ('cost_center', 'owner_email', 'email'),
    ('cost_center', 'owner_name', 'person_name'),
    ('purchase_order', 'buyer_name', 'person_name')
    AS t(source, column_name, kind)
),
expected AS (
  SELECT 'dev_silver' AS schema_name, explode(array(c.source, concat('silver_', c.source, '_clean'),
      concat('quarantine_', c.source))) AS table_name, c.column_name, c.kind
  FROM configured AS c
),
actual AS (
  SELECT schema_name, table_name, column_name, tag_value AS kind
  FROM procurement.information_schema.column_tags
  WHERE tag_name = 'pii' AND schema_name LIKE 'dev\_%'
)
SELECT 'configured but not tagged, or another kind' AS rule, count(*) AS violations,
  CASE WHEN count(*) = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual)
UNION ALL
SELECT 'tagged but not configured', count(*),
  CASE WHEN count(*) = 0 THEN 'OK' ELSE 'CHECK' END
FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected);
