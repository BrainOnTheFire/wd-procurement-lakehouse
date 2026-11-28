-- Stage 8 checks for the dev target. Run in the Databricks SQL editor, one statement at a time.
-- With another catalog or target, replace `procurement` and `dev_`.
-- Every query returns a `result` column, and every row must say OK.
--
-- Data: scale small, seed 42, day0 and any deltas, with or without bad files, after a
-- procurement_ingest run has reconciled them. Every manifest in the Volume must belong to a run
-- that the job has processed.
--
-- SCHEMA_DRIFT has no check here: the generator makes no such file, so it is covered by local
-- tests only and is unverified on dev.

-- 1. ingestion_log against the manifests: one row per file, with the manifest's number of
--    records and of quarantined rows, at least its duplicates, and the status that follows.
--    A bad file is REJECTED with the manifest's reason; all rows of a `missing_column` file are
--    quarantined. No other file is REJECTED or MISMATCH.
--    Expected: 1 row per file of the manifests, all OK. A row on one side only shows CHECK.
WITH manifests AS (
  SELECT files, rejections, bad_files
  FROM read_files(
    '/Volumes/procurement/dev_ops/manifests/*/expected_rejections.json',
    format => 'json',
    multiLine => true,
    schema => 'files ARRAY<STRUCT<source: STRING, file: STRING, records: INT>>,
      rejections ARRAY<STRUCT<file: STRING, expected_outcome: STRING>>,
      bad_files ARRAY<STRUCT<file: STRING, reason_code: STRING, expected_outcome: STRING,
      row_count: INT>>'
  )
),
files AS (
  SELECT entry.file AS file, entry.records AS records,
    size(filter(rejections,
      r -> r.file = entry.file AND r.expected_outcome = 'QUARANTINED')) AS quarantined,
    size(filter(rejections,
      r -> r.file = entry.file AND r.expected_outcome = 'DEDUPED')) AS duplicates,
    filter(bad_files, b -> b.file = entry.file) AS bad
  FROM (SELECT explode(files) AS entry, rejections, bad_files FROM manifests)
),
expected AS (
  SELECT file, records,
    quarantined + aggregate(
      filter(bad, b -> b.expected_outcome = 'QUARANTINED'),
      0, (total, b) -> total + b.row_count) AS quarantined,
    duplicates,
    -- NULL for a good file.
    try_element_at(bad, 1).reason_code AS reject_reason
  FROM files
)
SELECT coalesce(e.file, l.file) AS file, l.job_run_id, e.records, l.rows_bronze,
  l.rows_silver_clean, e.quarantined AS expected_quarantined, l.rows_quarantined,
  e.duplicates, l.rows_deduped, l.status, e.reject_reason AS expected_reason,
  l.reject_reason,
  CASE
    WHEN l.rows_bronze = e.records
      AND l.rows_quarantined = e.quarantined
      AND l.rows_deduped >= e.duplicates
      AND l.status = CASE
        WHEN e.reject_reason IS NOT NULL THEN 'REJECTED'
        WHEN e.quarantined > 0 THEN 'PARTIAL'
        ELSE 'LOADED'
      END
      AND l.reject_reason <=> e.reject_reason THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM expected AS e
FULL OUTER JOIN procurement.dev_ops.ingestion_log AS l ON l.file = e.file
ORDER BY result, file;

-- 2. Every row of ingestion_log reconciles, a file has one row, and its source is its folder.
--    Expected: 4 rows with 0 violations, all OK.
WITH log AS (
  SELECT * FROM procurement.dev_ops.ingestion_log
),
violations AS (
  SELECT 'rows_bronze != rows_silver_clean + rows_quarantined' AS rule,
    count_if(NOT (rows_bronze <=> rows_silver_clean + rows_quarantined)) AS violations
  FROM log
  UNION ALL
  SELECT 'more than one row for a file', count(*) - count(DISTINCT file)
  FROM log
  UNION ALL
  SELECT 'source is not the folder of the file',
    count_if(NOT (source <=> split_part(file, '/', 1)))
  FROM log
  UNION ALL
  -- The checks above would pass on an empty table.
  SELECT 'ingestion_log is empty', IF(count(*) = 0, 1, 0)
  FROM log
)
SELECT *, CASE WHEN violations = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM violations
ORDER BY rule;

-- 3. run_log per job run. A run that rejected a file or left a mismatch has a FAILED reconcile
--    and a notify_on_failure row; another run has a successful reconcile and no notify row.
--    A run that failed for another reason shows CHECK: read its error_message.
--    Expected: 1 row per job run, all OK.
WITH runs AS (
  SELECT job_run_id,
    count(*) - count(DISTINCT task) AS repeated_tasks,
    max(CASE WHEN task = 'ingest_pipeline' THEN status END) AS ingest_pipeline,
    max(CASE WHEN task = 'reconcile' THEN status END) AS reconcile,
    max(CASE WHEN task = 'notify_on_failure' THEN status END) AS notify_on_failure,
    max(CASE WHEN task = 'reconcile' THEN started_at END) AS reconcile_started_at,
    max(CASE WHEN task = 'reconcile' THEN finished_at END) AS reconcile_finished_at,
    max(CASE WHEN task = 'reconcile' THEN error_message END) AS reconcile_error
  FROM procurement.dev_ops.run_log
  GROUP BY job_run_id
),
rejected AS (
  SELECT job_run_id, count(*) AS files
  FROM procurement.dev_ops.ingestion_log
  WHERE status IN ('REJECTED', 'MISMATCH')
  GROUP BY job_run_id
)
SELECT r.*, coalesce(f.files, 0) AS rejected_or_mismatched,
  CASE
    WHEN r.repeated_tasks = 0 AND r.ingest_pipeline = 'SUCCESS'
      AND r.reconcile_started_at <= r.reconcile_finished_at
      AND CASE
        WHEN coalesce(f.files, 0) > 0
          THEN r.reconcile = 'FAILED' AND r.notify_on_failure = 'FAILED'
            AND r.reconcile_error IS NOT NULL
        ELSE r.reconcile = 'SUCCESS' AND r.notify_on_failure IS NULL
          AND r.reconcile_error IS NULL
      END THEN 'OK'
    ELSE 'CHECK'
  END AS result
FROM runs AS r
LEFT JOIN rejected AS f ON f.job_run_id = r.job_run_id
ORDER BY reconcile_started_at;

-- 4. expectation_metrics. A dataset that an update did not refresh has no rows, and a run may
--    have none at all: the number of rows is shown, not checked.
--    Expected: 3 rows with 0 violations, all OK.
WITH metrics AS (
  SELECT * FROM procurement.dev_ops.expectation_metrics
),
violations AS (
  SELECT 'more than one row per run, update, flow, dataset and expectation' AS rule,
    count(*) - count(DISTINCT struct(job_run_id, update_id, flow, dataset, expectation))
      AS violations,
    count(*) AS metric_rows
  FROM metrics
  UNION ALL
  SELECT 'a name or count is missing',
    count_if(update_id IS NULL OR dataset IS NULL OR expectation IS NULL
      OR passed_records IS NULL OR failed_records IS NULL),
    count(*)
  FROM metrics
  UNION ALL
  SELECT 'metrics of a job run that run_log does not have',
    count_if(job_run_id NOT IN (SELECT job_run_id FROM procurement.dev_ops.run_log)),
    count(*)
  FROM metrics
)
SELECT *, CASE WHEN violations = 0 THEN 'OK' ELSE 'CHECK' END AS result
FROM violations
ORDER BY rule;
