-- Stage 7a check for the dev target: did the last pipeline update run the deployed package?
-- With another catalog or target, replace `procurement` and `dev_`.
--
-- The parameter is the content hash of the wheel that the deployed pipeline installs:
--   uv run python -m procurement.ops.deployed_package --target dev
-- The Databricks SQL editor asks for the value of :expected_content_hash.
--
-- Expected: 1 row, OK. NOT OK also means a deploy that no update has run yet. A value that is
-- not a SHA-256, such as `unbuilt`, is never OK.
--
-- The row of ops.pipeline_package is its own flow: it says which package the update that wrote
-- it had imported, not that every other table of that update was refreshed. Check the state of
-- the update as well.
SELECT
  CASE
    WHEN count(*) = 1
      AND count_if(content_hash = :expected_content_hash AND content_hash RLIKE '^[0-9a-f]{64}$') = 1
      THEN 'OK'
    ELSE 'NOT OK'
  END AS result,
  :expected_content_hash AS expected_content_hash,
  max(content_hash) AS recorded_content_hash,
  max(git_sha) AS git_sha,
  bool_or(git_dirty) AS git_dirty,
  max(built_at) AS built_at,
  max(recorded_at) AS recorded_at,
  count(*) AS recorded_rows
FROM procurement.dev_ops.pipeline_package;
