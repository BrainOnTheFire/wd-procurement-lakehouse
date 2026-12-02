# Runbook

How to operate the deployed project. Why it works this way: [architecture.md](architecture.md).
Each procedure ends with **Tried**: what of it has actually been run. Treat the rest with care.

| Procedure | When |
|---|---|
| [Before any change](#before-any-change) | always |
| [A failed ingest run](#a-failed-ingest-run) | you got the failure email |
| [A failed apply_tags task](#a-failed-apply_tags-task) | the run failed, but the update and `reconcile` succeeded |
| [New run or repair](#new-run-or-repair) | after the cause is known |
| [Unresolved MISMATCH](#unresolved-mismatch) | `ingestion_log` keeps a `MISMATCH` |
| [Full refresh](#full-refresh) | tables must be rebuilt from the files |
| [Trigger: pause and unpause](#trigger-pause-and-unpause) | before and after a demo |
| [Stale package check](#stale-package-check) | is the deployed code the one that ran? |
| [CD failures](#cd-failures) | the CD workflow is red, or `prod` must go back |

## Before any change

| Target | `<t>` | Schemas | Job and pipeline names |
|---|---|---|---|
| dev | `dev` | `procurement.dev_bronze`, `…dev_silver`, `…dev_gold`, `…dev_ops` | prefixed with `[dev <user>]` |
| prod | `prod` | `procurement.bronze`, `…silver`, `…gold`, `…ops` | no prefix |

- Replace `<t>`, `<ops>` (for example `procurement.dev_ops`), `<bronze>` and `<silver>` below. SQL
  runs in the Databricks SQL editor. With several CLI profiles, add `-p <profile>`.
- IDs of the deployed jobs and pipeline: `databricks bundle summary -t <t>`.
- **Nothing else should be running.** `dev` and `prod` share one Free Edition quota, and only one
  pipeline of a type may be active: `databricks jobs list-runs --active-only`, and check the
  pipeline pages for a running update. Do not merge to `main` while you work on `prod`: CD
  deploys and runs it.
- **Deploy `prod` through [CD](#cd-failures).** `bundle run -t prod` runs what is deployed and is
  fine from a developer machine; `bundle deploy -t prod` would ship whatever your working tree
  holds.

## A failed ingest run

1. Read the error of the run:

   ```sql
   SELECT job_run_id, task, status, finished_at, error_message
   FROM <ops>.run_log
   ORDER BY job_run_id DESC, task
   LIMIT 12;
   ```

   `run_log` can be empty for a run that failed before `reconcile` wrote it. Then open the run in
   the Jobs UI.
2. Act on what it says:

| Message | Meaning | Next |
|---|---|---|
| `REJECTED MISSING_COLUMN`, `REJECTED EMPTY_FILE`, `REJECTED SCHEMA_DRIFT` | a bad file; the other files were processed | [A rejected file](#a-rejected-file) |
| `MISMATCH <file>: bronze … != clean … + quarantined …` | rows are unaccounted for | [Unresolved MISMATCH](#unresolved-mismatch); first let one new run try |
| `unresolved <file>: …` | a logged file has no rows now | [Unresolved MISMATCH](#unresolved-mismatch) |
| `ingest_pipeline did not succeed: …` | the pipeline update failed | read its error (below), fix it, then [repair or run again](#new-run-or-repair) |
| `expectation metrics: …` | only the metrics query failed; `ingestion_log` is written | fix, then repair |

Errors of the pipeline (only its owner may read the event log), also visible on the pipeline page:

```sql
SELECT timestamp, message, error
FROM event_log('<pipeline_id>')
WHERE level = 'ERROR'
ORDER BY timestamp DESC
LIMIT 20;
```

### A rejected file

- **Later runs are not blocked.** A `REJECTED` row is final for every other job run, so the next
  run succeeds if nothing else is wrong.
- **The file is not repaired.** Send the corrected data as a file with a **new name**. Auto Loader
  is not expected to read a name again.
- **Its rows stay where they are.** With `MISSING_COLUMN` on a required column, every row is
  quarantined, and `EMPTY_FILE` has none. With `SCHEMA_DRIFT`, rows that passed the row rules are
  in silver and gold: `reconcile` reports the file and removes nothing.

**Tried:** on `dev`, runs failed for a missing-column file and for an empty file, both emails
arrived, and a later run succeeded. `SCHEMA_DRIFT` has local tests only. The event log query for
errors has not been run, and no failure email of a `prod` run has been seen.

## A failed apply_tags task

The task `apply_tags` ([why it exists](architecture.md#tags)) runs after a successful update. If it
fails, the run is `FAILED` and the job's failure email goes out, but:
- **The data is fine.** The update and `reconcile` of that run succeeded and their results stay
  valid. Only tags can be missing or out of date, and tags are metadata only.
- **`run_log` has no failure row** for it, and `notify_on_failure` did not run: both look at the
  update and `reconcile` only. The run page and the task output are the evidence.

Read the output of the `apply_tags` task. A failed statement does not stop the others, so every
failure is listed at the end, each with its statement and error.

| Message | Likely cause | Fix |
|---|---|---|
| permission denied, `APPLY TAG`, or `ASSIGN` | the user of the job cannot tag that object, or `pii` has become a governed tag and the user lacks `ASSIGN` on it | grant it, or run the job as the owner of the objects |
| `UC_TAG_POLICY_VALUE_NOT_ALLOWED` | `pii` is a governed tag and a kind in `pii_columns` is not among its allowed values | add the kind to the tag policy, or correct `pii_columns` |
| `has no column [...] (pii_columns)` | a silver table of a source lacks a configured column: the configuration and the tables disagree | fix `conf/sources.yml` or the silver definition; deploy |
| table or column not found | an object was dropped between the listing and the statement | run it again |

Then run only that task, without a new pipeline update. Nothing depends on it, so a repair re-runs
nothing else:

```bash
databricks jobs repair-run <run_id> --rerun-all-failed-tasks
```

or, from a fresh run, `databricks jobs run-now --json '{"job_id": <job id>, "only": ["apply_tags"]}'`
(the job id: `databricks bundle summary -t <t>`). Check the result with
[stage9b_tags_checks.sql](../tests/integration/stage9b_tags_checks.sql). A run that finds the tags in
place prints `tags are up to date`.

## New run or repair

| | New run | Repair |
|---|---|---|
| Command | `databricks bundle run procurement_ingest -t <t>` | `databricks jobs repair-run <run_id> --rerun-all-failed-tasks --rerun-dependent-tasks` |
| Job run ID | new | the same |
| Files that `reconcile` checks | those without a final status | those, **and the files of this run**, again |
| After a `REJECTED` file | succeeds | fails again, for the same file |
| `run_log` | new rows | replaces the rows of the run, so the first error message is lost |
| Use it | by default | to finish a run that failed for a passing reason, such as a failed update |

- Copy the `error_message` first if you will repair.
- Neither re-reads files: the pipeline keeps its own state. Re-applied records are safe, because
  `AUTO CDC` orders them by their sequence column.

**Tried:** new runs, on `dev` and `prod`. **No repair has been run.** That a retry or repair checks
the files of its run again is covered by local tests. Not known: which job start time a repair
gets, which decides the updates whose expectation metrics are read and which files still count as
newly arrived.

## Unresolved MISMATCH

`MISMATCH` means `rows_bronze != rows_silver_clean + rows_quarantined`. It is never final: every
later run checks the file again, and **every run fails while it remains**. So does the
[`smoke`](architecture.md#smoke-checks) job, and with it CD.

**1. Find the files and count their rows now.**

```sql
SELECT * FROM <ops>.ingestion_log WHERE status = 'MISMATCH';

-- For one file, for example <source> = supplier, <file> = supplier/supplier_20251231_230000.csv
SELECT 'bronze' AS layer, count(*) AS row_count FROM <bronze>.bronze_<source>
WHERE endswith(_source_file, '/<file>')
UNION ALL
SELECT 'clean', count(*) FROM <silver>.silver_<source>_clean
WHERE endswith(_source_file, '/<file>')
UNION ALL
SELECT 'quarantine', count(*) FROM <silver>.quarantine_<source>
WHERE endswith(_source_file, '/<file>');
```

**2. Fix the cause, then start a new run.**

| What you see | Likely cause | Fix |
|---|---|---|
| bronze has rows, clean and quarantine have fewer; the update failed | the update stopped between the layers | fix the update error; the next successful update processes the rest |
| the counts now add up | the log row is from an earlier state | only a new run is needed |
| some or all tables lost the rows of a file | a full or partial refresh, or a manual change | [full refresh](#full-refresh), if the file is still in `landing` |
| it persists after a successful update | not explained by the design | keep the evidence of step 1 and investigate; do not clear the row |

A successful run that finds the counts equal writes the new counts and status to the row. Nothing
else is needed.

**3. Clear the row only if its rows cannot come back,** for example because the file was removed
and a full refresh has dropped its rows. Clearing hides the evidence; it repairs nothing.

1. Save the row: copy the result of step 1 into your notes or the issue.
2. Check whether the file is still in the Volume:

   ```bash
   databricks fs ls dbfs:/Volumes/procurement/<ops schema>/landing/<source>
   ```

3. **If the file is there and has no rows, decide first.** A listed file without a log row and
   without rows counts as new and empty: the next run logs it `REJECTED` `EMPTY_FILE` and fails
   once. Either accept that one failed run (the row is then final), or keep a copy and remove the
   file:

   ```bash
   databricks fs cp dbfs:/Volumes/procurement/<ops schema>/landing/<file> <local folder>/
   databricks fs rm dbfs:/Volumes/procurement/<ops schema>/landing/<file>
   ```

   A removed file is not part of any later full refresh.
4. Delete the one row:

   ```sql
   DELETE FROM <ops>.ingestion_log WHERE file = '<source>/<name>' AND status = 'MISMATCH';
   ```

5. Start a new run. It should succeed (or fail once, if you kept an empty file), and
   `SELECT count(*) FROM <ops>.ingestion_log WHERE status = 'MISMATCH'` should give 0.

**Tried:** local tests only, for the rules this relies on. No `MISMATCH` has occurred on `dev` or
`prod`, and none of these steps has been run there.

## Full refresh

Drops the pipeline's tables and loads **every file that is in `landing` now**. Use it after a change
that stored rows cannot take (a changed rule or column), or when tables are damaged. A normal
deploy and run is enough for everything else.

**Know before you start**
- The files in `landing` are the only source. Rows of a removed file are gone for good, and its
  `ingestion_log` row stays.
- SCD-2 history is rebuilt from the records of the files. `AUTO CDC` orders them by `updated_at`.
- Results can differ from before: all rows are checked again, against the references as they are
  during the rebuild, so a row once quarantined as `UNKNOWN_FK` could pass. The
  [self-reference check](architecture.md#silver--validated-typed-versioned) only knows the keys of
  the files that were reloaded.
- It does not reset `run_log`, `ingestion_log` or `expectation_metrics`.
- **`reconcile` does not check the rebuilt tables by itself:** the files already have a final
  status. Steps 2 and 4 make it check them.
- It costs quota: one rebuild and one ingest run. Refreshing single tables is not covered here;
  a streaming table that reads a reset one may need a refresh too.

**Steps** (trigger paused)

1. Check the [prerequisites](#before-any-change), then back up the log:

   ```sql
   CREATE TABLE <ops>.ingestion_log_before_refresh AS SELECT * FROM <ops>.ingestion_log;
   ```

2. Rebuild:

   ```bash
   databricks bundle run procurement_pipeline -t <t> --full-refresh-all
   ```

   Continue only if the update succeeded.
3. Reopen the good files. `MISMATCH` is the one status that every run checks again:

   ```sql
   UPDATE <ops>.ingestion_log SET status = 'MISMATCH' WHERE status IN ('LOADED', 'PARTIAL');
   ```

   `REJECTED` rows stay as they are (an empty file would turn into an unresolved one). Until step 4
   has succeeded, `smoke` and CD fail.
4. Run `databricks bundle run procurement_ingest -t <t>`. It checks every reopened file again and
   writes its counts and status. A file whose rows did not come back fails the run as
   `unresolved`: see [Unresolved MISMATCH](#unresolved-mismatch).

**Verify**

```sql
-- Files whose result changed. Expected: no rows; explain each one that appears.
SELECT file, b.status AS status_before, a.status AS status_after,
  b.rows_bronze AS bronze_before, a.rows_bronze AS bronze_after,
  b.rows_silver_clean AS clean_before, a.rows_silver_clean AS clean_after,
  b.rows_quarantined AS quarantined_before, a.rows_quarantined AS quarantined_after
FROM <ops>.ingestion_log_before_refresh AS b
FULL OUTER JOIN <ops>.ingestion_log AS a USING (file)
WHERE NOT (b.status <=> a.status AND b.rows_bronze <=> a.rows_bronze
  AND b.rows_silver_clean <=> a.rows_silver_clean
  AND b.rows_quarantined <=> a.rows_quarantined);
```

`REJECTED` files were not counted again, so this does not compare their rebuilt rows. Then run
[`smoke`](#stale-package-check), and on `dev` the stage checks in
[tests/integration/](../tests/integration/) that fit the loaded data. Drop the backup table when you
are done. The reopened rows now carry the new job run ID; the backup has the old ones.

**Tried:** **no full refresh has been run on this project**, and nothing above has been run as a
procedure. That a rebuild gives the same SCD-2 history is expected from the design, not observed.
Try it on `dev` first.

## Trigger: pause and unpause

The file arrival trigger of `procurement_ingest` is **paused by default on both targets**. While it
is on, any new file under `ops.landing` starts a run, after 60 quiet seconds. A run started by hand
works either way.

| | Unpause | Pause again |
|---|---|---|
| dev | `databricks bundle deploy -t dev --var ingest_trigger_pause_status=UNPAUSED` | `databricks bundle deploy -t dev` |
| prod (preferred) | GitHub → Actions → **CD** → Run workflow, branch `main`, `trigger_pause_status` = `UNPAUSED` | the same with `PAUSED` |
| prod (only if GitHub is not available) | from a clean, current `main`: `databricks bundle deploy -t prod --var ingest_trigger_pause_status=UNPAUSED` | `databricks bundle deploy -t prod` |

- A run of the CD workflow does all its steps, including an ingest run and `smoke`. Wait for it
  to finish before you add files.
- **The next deploy without the setting pauses it again,** also a merge that CD deploys. GitHub
  keeps only one waiting CD run, so a merge can replace a queued `UNPAUSED` run.
- Verify the status: `databricks jobs get <job_id>`, field `settings.trigger.pause_status`.
- **Pause when you are done,** and verify it.
- Do not rely on unpausing to pick up files that are already there: start a run by hand. On `dev`,
  files present when the trigger was first deployed started no run.

**Tried:** unpausing on `dev` with `--var`, with the trigger starting runs, and pausing by a plain
deploy. **Not tried:** a CD run started by hand, an unpaused trigger on `prod`, and whether files
that arrive while it is paused start a run after unpausing.

## Stale package check

Did the last update run the deployed package? ([why](architecture.md#package-record-and-check))
Run a pipeline update after the deploy, then get the hash of the deployed wheel:

```bash
uv run python -m procurement.ops.deployed_package --target <t>
```

Then compare it with the recorded one, in either way:

- **`smoke` job** (also checks the tables; this is what CD does):

  ```bash
  databricks bundle run smoke -t <t> --params expected_content_hash=<hash>
  ```

  Read its `package` line. It prints `recorded_at`; compare it with the time of your update.
- **SQL:** [stage7a_package_checks.sql](../tests/integration/stage7a_package_checks.sql) with the
  hash as `:expected_content_hash`. The file names `procurement.dev_ops`; change it for `prod`.

**Also check that the update succeeded:** the record is a flow of its own. With unchanged package
files a deploy keeps the hash, so the check can pass before any update has run that deploy.

**If the hash differs**
1. Has a successful update run since the deploy? If not, run one and check again.
2. Is pipeline development mode off? `databricks pipelines get <pipeline_id>`: `spec.development`
   must be false or absent. With it, warm compute kept running old code
   ([evidence](architecture.md#3-unity-catalog-layout)). Also check that nobody started a
   development update by hand.
3. Still different: do not trust the tables of that update. Keep the output, and investigate before
   another deploy replaces the evidence.

**Tried:** the SQL check on `dev`, both OK and NOT OK; `smoke` OK on `dev` and `prod`, and failing
on `dev` with a deliberately wrong hash. Real stale code has not occurred since development mode was
turned off.

## CD failures

[cd.yml](../.github/workflows/cd.yml) deploys `prod` on a push to `main` that changes more than
Markdown and `docs/` ([steps](architecture.md#continuous-deployment)). The first failed step stops
it. **What was deployed before that step stays deployed.**

| Failed step | Look at | Usual action |
|---|---|---|
| checks | the lint or test output | fix by pull request; nothing was deployed |
| Deploy: authentication | the token | create a new token **for the same user** and update the `DATABRICKS_TOKEN` secret. The deploy location contains the user name: another user would create a second set of resources over the same tables |
| Deploy: asks for approval | which resource it would delete or recreate | stop. Review with `databricks bundle plan -t prod`; a recreated pipeline can lose its tables. Do not add `--auto-approve` to CD |
| Set up | the job run | `setup` creates only what is missing. A changed column of an existing table needs a manual `ALTER TABLE` |
| Ingest | `run_log`: [A failed ingest run](#a-failed-ingest-run); if only `apply_tags` failed: [A failed apply_tags task](#a-failed-apply_tags-task) | fix the data or the code |
| Read the hash | the CLI error | check that the pipeline is deployed and has one wheel |
| Smoke | the `FAILED` lines of the task | `package`: [Stale package check](#stale-package-check); `ingestion_log`: [Unresolved MISMATCH](#unresolved-mismatch); `bronze` or `fct_spend`: the pipeline update and its tables |
| any, with a quota message, or compute that does not start | quota | Free Edition stops compute when the daily quota is used up. Wait for the reset, then run CD again |
| timeout after 30 minutes | the Jobs UI | the Databricks run goes on. Cancel it there, or with `databricks jobs cancel-run <run_id>` |
| a pipeline update that cannot start | other active updates | wait for the `dev` update, or stop it |

- **Run it again:** after a cause outside the code, "Re-run failed jobs" or Run workflow on
  `main`.
- **Go back:** revert the commit by pull request and merge it. CD deploys the reverted code. This
  does not undo changes to data or tables.
- **Careful with re-running an old CD run:** it deploys the commit of that run, which can be older
  than what is in `prod`.

**Tried:** one successful CD run after a push to `main`
([2026-11-28](architecture.md#first-cd-run), 6 min 35 s). **No CD run has
failed**, none has been started by hand, and no revert has been tried. The actions for quota,
approval, token and concurrent updates come from the design and the tools' documentation, not from
an incident.
