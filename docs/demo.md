# Demo script — DRAFT

> **Draft, not rehearsed.** It is still to be refined with a reviewer. None of these steps has
> been run on `prod`, which holds day 0 only. The expected data (quarantine, SCD-2 versions,
> `fct_spend`) was checked on `dev` (2026-11-28, same seed and scale), where deltas 1–3 ran
> through the pipeline alone, before the ingest job existed, and without a bad file. The expected
> **file statuses of each act** are derived from the generator's manifests and the reconcile
> rules; they have not been observed in this form.

**Story:** a file lands, the lakehouse processes it by itself, bad rows are set aside, a bad file
is reported, and an old invoice keeps the payment terms of its day.

## Before you start

- **Once per fresh `prod`.** The demo loads deltas 1–4. A day is not loaded twice, and there is no
  reset. `prod` must hold day 0 only:
  `SELECT count(*) FROM procurement.ops.ingestion_log` gives 10.
- **Time:** about 6–7 minutes per delta on the `dev` timings (the trigger started a run 79–107 s
  after `generate_data` returned; full runs took 248–312 s), plus a CD run at the start and at the
  end. Plan 45 minutes for all of it live.
- `dev` idle, nothing to merge, quota left for 4 ingest runs and 2 CD runs.
- Open: the job `procurement_ingest`, the pipeline `procurement_pipeline`, a SQL editor, the inbox
  of the deploying user, and the [architecture diagram](img/architecture.svg).

## Act 0 — unpause and look around

GitHub → Actions → **CD** → Run workflow on `main` with `trigger_pause_status` = `UNPAUSED`
([runbook](runbook.md#trigger-pause-and-unpause)). Wait until it is green.

While it runs, show: the job (3 tasks, their conditions, the file arrival trigger), then the
pipeline graph (bronze → clean and quarantine → silver → gold), generated from
[sources.yml](../conf/sources.yml).

If the trigger does not start a run in the next acts within about 3 minutes, start it by hand:
`databricks bundle run procurement_ingest -t prod`. Do not do both.

**Generate one delta at a time, in order,** and wait for its run to end before the next one.

## Act 1 — a good delta reaches every layer

```bash
databricks bundle run generate_data -t prod --params run=delta,day=1
```

Say: nobody starts the job; the new files do.

```sql
-- The files of the last reconciled run: 2 LOADED, 5 PARTIAL are expected.
SELECT source, file, rows_bronze, rows_silver_clean, rows_quarantined, rows_deduped, status
FROM procurement.ops.ingestion_log
WHERE job_run_id = (
  SELECT job_run_id FROM procurement.ops.run_log
  WHERE task = 'reconcile' ORDER BY started_at DESC LIMIT 1)
ORDER BY source;

-- Bad rows are kept, with the reason. exchange_rate: 16 rows, 13 clean, 3 quarantined
-- (NULL_KEY, BAD_TYPE, OUT_OF_RANGE). Its duplicate row is not here: AUTO CDC keeps one.
SELECT reason_code, reason_detail, rate_date, currency_code, rate_to_usd
FROM procurement.silver.quarantine_exchange_rate;
```

Then walk one source through the layers in Catalog Explorer: `bronze.bronze_exchange_rate` →
`silver.exchange_rate` → the gold tables, and show Lineage.

Say: `rows_bronze = rows_silver_clean + rows_quarantined` for every file; no row disappears.

## Act 2 — SCD Type 2

In delta 1, `SUP-00019` changed only its email, which is not tracked: look now, and again after
delta 2.

```sql
SELECT supplier_id, payment_terms_code, status, contact_email, updated_at, __START_AT, __END_AT
FROM procurement.silver.supplier
WHERE supplier_id = 'SUP-00019'
ORDER BY __START_AT;
```

| When | Expected |
|---|---|
| after delta 1 | **one** version, `NET15`, with the new email: updated in place |
| after delta 2 | **two** versions: `NET15` ending `2026-01-02T21:48:56Z`, then `NET30`, current |

```bash
databricks bundle run generate_data -t prod --params run=delta,day=2
```

Expected files: 3 `LOADED`, 5 `PARTIAL`.

Say: only a change of a tracked column makes a version. Records that arrive late are filed into
the history by `updated_at` and leave the current version unchanged.

## Act 3 — a bad file fails the run

```bash
databricks bundle run generate_data -t prod --params run=delta,day=3,bad_file=missing_column
```

This writes the normal files of delta 3, **the same as without the option** (compared locally,
byte for byte), plus a supplier file with 5 rows and no `supplier_id` column.

Expected:
- `reconcile` fails, `notify_on_failure` runs and fails, the run is `FAILED`, an email arrives.
- `ingestion_log`: 1 file `LOADED`, 5 `PARTIAL`, 1 `REJECTED` `MISSING_COLUMN`
  (`supplier/supplier_20260103_230001.csv`, 5 rows, all quarantined).
- The valid files of the delta are in silver and gold: a bad file does not hold them back.

```sql
SELECT task, status, error_message FROM procurement.ops.run_log
WHERE job_run_id = (
  SELECT job_run_id FROM procurement.ops.run_log
  WHERE task = 'reconcile' ORDER BY started_at DESC LIMIT 1);

SELECT reason_code, reason_detail, supplier_name, _source_file
FROM procurement.silver.quarantine_supplier
WHERE endswith(_source_file, 'supplier_20260103_230001.csv');
```

Say: only a file-level defect rejects a file. Any number of bad rows never does. The last task
fails on purpose: a run whose last task succeeds counts as successful and would send no email.

## Act 4 — point-in-time in `fct_spend`

The showcase. Do it **before delta 4**, so that the numbers match.

```sql
SELECT f.invoice_id, f.invoice_date, f.payment_terms_code AS terms_on_invoice_date,
  s.payment_terms_code AS terms_if_joined_to_current, f.terms_due_date, f.amount_usd
FROM procurement.gold.fct_spend AS f
JOIN procurement.silver.supplier AS s
  ON s.supplier_id = f.supplier_id AND s.__END_AT IS NULL
WHERE f.supplier_id = 'SUP-00019'
ORDER BY f.invoice_date;
```

Expected: 21 rows. The 20 invoices from before the change say `NET15`; `INV-0000411` (2026-01-03,
from delta 3) says `NET30`. The control column says `NET30` on every row: a join to the current
version would rewrite the history of 20 invoices.

Show the join condition ([the rule](architecture.md#gold--materialized-views)):

```sql
to_date(v.__START_AT) <= business_date
AND (v.__END_AT IS NULL OR business_date < to_date(v.__END_AT))
```

Say: by day, start included, end excluded, so at most one version matches. `BETWEEN` would match
two on a day where a version changes at midnight.

## Act 5 — recovery

```bash
databricks bundle run generate_data -t prod --params run=delta,day=4
```

Expected: the run succeeds, 1 file `LOADED`, 5 `PARTIAL`.

```sql
SELECT job_run_id, file, status, reject_reason FROM procurement.ops.ingestion_log
WHERE status = 'REJECTED';
```

The rejected file keeps its row from the run of act 3 and did not fail this one.

Say exactly this much: the pipeline **is not blocked** by the bad file, and it did not need a
manual step. The bad file is **not repaired**: the source would send corrected data under a new
name, which the generator does not simulate.

## Act 6 — pause again

Run **CD** on `main` with `trigger_pause_status` = `PAUSED`, then check
`settings.trigger.pause_status` of the job. The run's `smoke` step is expected to pass: it allows
rejected files.

## Short version (about 10 minutes)

For an interview: show act 1–3 results from an earlier full run (job run history,
`ingestion_log`, the email), and run only the act 4 query live. It needs no trigger and no
compute beyond the SQL warehouse.

## To settle with the reviewer

- Live on `prod` once, or a recording plus live queries?
- Is act 2 worth a live run, or only its query after the fact?
- Not tried before the first rehearsal: a CD run started by hand, the trigger and the failure
  email on `prod`, and every step above in this order.
